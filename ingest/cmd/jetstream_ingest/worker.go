package main

import (
	"context"
	"sync"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/jetstream_ingest"
)

type batchJob struct {
	batch          []common.LikeDoc
	tombstoneBatch []common.LikeTombstoneDoc
	deleteBatch    []common.DeleteDoc
	timeUs         int64
	batchCount     int
	tombstoneCount int
	skipCount      int
}

// buildDeleteJob turns unlike events into a job for esWorker. An unlike names
// only the like, so it looks up the likes in Elasticsearch to learn which posts
// they were on. final marks the shutdown batch, for the log lines only.
func buildDeleteJob(ctx context.Context, esClient *elasticsearch.Client, deleteMessages []common.JetstreamMessage, lastTimeUs int64, skippedCount int, final bool, logger *common.IngestLogger) batchJob {
	fetchedFor, missingFor := "deletion", "deletion"
	if final {
		fetchedFor, missingFor = "final deletion batch", "final deletion"
	}

	// Fetch existing like documents from Elasticsearch
	likeIDs := make([]common.LikeIdentifier, len(deleteMessages))
	for i, delMsg := range deleteMessages {
		likeIDs[i] = common.LikeIdentifier{
			AtURI:     delMsg.GetAtURI(),
			AuthorDID: delMsg.GetAuthorDID(),
		}
	}

	likeDocs, err := common.BulkGetLikes(ctx, esClient, "likes", likeIDs, logger)
	if err != nil {
		logger.Error("Failed to fetch like documents for %s: %v", fetchedFor, err)
		// Continue processing - we'll skip tombstone creation for missing docs
	}

	// Build tombstone and delete batches
	var tombstoneBatch []common.LikeTombstoneDoc
	var deleteBatch []common.DeleteDoc

	for _, delMsg := range deleteMessages {
		atURI := delMsg.GetAtURI()
		authorDID := delMsg.GetAuthorDID()

		// Check if we found the like document
		if likeDoc, found := likeDocs[atURI]; found {
			// Create tombstone with subject_uri from ES
			tombstone := common.CreateLikeTombstoneDoc(delMsg, likeDoc.SubjectURI)
			tombstoneBatch = append(tombstoneBatch, tombstone)
		} else {
			// This isn't an error since we won't always have the original like document
			logger.Debug("Like document not found for %s, skipping tombstone: at_uri=%s", missingFor, atURI)
		}

		// Always add to delete batch (idempotent operation)
		deleteBatch = append(deleteBatch, common.DeleteDoc{
			DocID:     atURI,
			AuthorDID: authorDID,
		})
	}

	return batchJob{
		batch:          make([]common.LikeDoc, 0),
		tombstoneBatch: tombstoneBatch,
		deleteBatch:    deleteBatch,
		timeUs:         lastTimeUs,
		batchCount:     0,
		tombstoneCount: len(tombstoneBatch),
		skipCount:      skippedCount,
	}
}

// esWorker processes batches of documents and writes them to Elasticsearch
func esWorker(ctx context.Context, id int, batchChan <-chan batchJob, esClient *elasticsearch.Client, cursorMu *sync.Mutex, pendingCursor *int64, hasPendingUpdate *bool, pendingBatchCount *int, pendingSkipCount *int, dryRun bool, logger *common.IngestLogger, qualityCfg *common.QualityPromotionConfig, coalescer *common.LikeCountCoalescer, historyInvalidator *jetstream_ingest.HistoryInvalidator, wg *sync.WaitGroup) {
	defer wg.Done()

	batchCounter := 0
	for job := range batchChan {
		// Buffered jobs may remain after cancellation; do not start another write.
		if ctx.Err() != nil {
			return
		}
		batchCounter++
		// Calculate freshness once at start
		freshnessSeconds := common.CalculateFreshness(job.timeUs)
		logger.Metric("freshness_sec", float64(freshnessSeconds))
		logger.Metric("freshness_sec_gauge", float64(freshnessSeconds))
		success := true

		// Handle tombstone and deletion batch
		// Known bug, ingex#587: when BulkGetLikes finds no likes there are no
		// tombstones, so deleteBatch is dropped too.
		if len(job.tombstoneBatch) > 0 {
			// Index tombstones FIRST (critical for data preservation)
			if err := common.BulkIndexLikeTombstones(ctx, esClient, "like_tombstones", job.tombstoneBatch, dryRun, logger); err != nil {
				logger.Error("Worker %d: Failed to bulk index like tombstones: %v", id, err)
				success = false
			} else {
				if dryRun {
					logger.Debug("Worker %d: Dry-run: Would index %d like tombstones", id, job.tombstoneCount)
				} else {
					logger.Debug("Worker %d: Indexed %d like tombstones", id, job.tombstoneCount)
				}

				// Only delete if tombstone indexing succeeded
				if len(job.deleteBatch) > 0 {
					if err := common.BulkDelete(ctx, esClient, "likes", job.deleteBatch, dryRun, logger); err != nil {
						logger.Error("Worker %d: Failed to bulk delete likes: %v", id, err)
						success = false
					} else {
						if dryRun {
							logger.Debug("Worker %d: Dry-run: Would delete %d likes (freshness: %ds)", id, len(job.deleteBatch), freshnessSeconds)
						} else {
							logger.Debug("Worker %d: Deleted %d likes (freshness: %ds)", id, len(job.deleteBatch), freshnessSeconds)
						}

						// An unlike changes the author's like history too.
						unliked := make([]common.LikeDoc, len(job.tombstoneBatch))
						for i, tombstone := range job.tombstoneBatch {
							unliked[i] = common.LikeDoc{AuthorDID: tombstone.AuthorDID}
						}
						historyInvalidator.NoteIndexed(unliked)

						// Decrement like counts on posts
						updates := make([]common.LikeCountUpdate, len(job.tombstoneBatch))
						for i, tombstone := range job.tombstoneBatch {
							updates[i] = common.LikeCountUpdate{
								SubjectURI: tombstone.SubjectURI,
								Increment:  -1,
							}
						}

						writeLikeCounts(ctx, esClient, coalescer.Route(updates), coalescer, qualityCfg, dryRun, logger)
					}
				}
			}
		}

		// Handle like creation batch
		if len(job.batch) > 0 {
			if err := common.BulkIndexLikes(ctx, esClient, "likes", job.batch, dryRun, logger); err != nil {
				logger.Error("Worker %d: Failed to bulk index likes: %v", id, err)
				success = false
			} else {
				if dryRun {
					logger.Debug("Worker %d: Dry-run: Would index %d likes (skipped: %d, freshness: %ds)", id, job.batchCount, job.skipCount, freshnessSeconds)
				} else {
					logger.Debug("Worker %d: Indexed %d likes (skipped: %d, freshness: %ds)", id, job.batchCount, job.skipCount, freshnessSeconds)
				}

				historyInvalidator.NoteIndexed(job.batch)

				// Update like counts on posts
				updates := make([]common.LikeCountUpdate, len(job.batch))
				for i, like := range job.batch {
					updates[i] = common.LikeCountUpdate{
						SubjectURI: like.SubjectURI,
						Increment:  1,
					}
				}

				writeLikeCounts(ctx, esClient, coalescer.Route(updates), coalescer, qualityCfg, dryRun, logger)
			}
		}

		// Log info every 100 batches
		if batchCounter%100 == 0 {
			logger.Info("Worker %d: Processed %d batches (~%d documents)", id, batchCounter, batchCounter*100)
			batchCounter = 0
		}

		// Save cursor after successful batch operations
		if success && !dryRun {
			// Record cursor and batch stats for throttled logging (logged every 10 seconds by state writer goroutine)
			// This is necessary to avoid a GSE ratelimit on state file writes
			cursorMu.Lock()
			if job.timeUs > *pendingCursor {
				*pendingCursor = job.timeUs
				*hasPendingUpdate = true
			}
			*pendingBatchCount += job.batchCount
			*pendingSkipCount += job.skipCount
			cursorMu.Unlock()
		}
	}
}
