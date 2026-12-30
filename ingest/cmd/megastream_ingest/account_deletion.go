package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/greenearth/ingest/internal/common"
)

// handleAccountDeletion handles account deletion events by querying and deleting all posts and likes
func handleAccountDeletion(
	ctx context.Context,
	msg common.MegaStreamMessage,
	esClient *elasticsearch.Client,
	dryRun bool,
	logger *common.IngestLogger,
	deletedCount *int,
) error {
	authorDID := msg.GetAuthorDID()
	logger.Debug("Processing account deletion for DID: %s", authorDID)

	// Create 1-minute timeout context for queries
	queryCtx, queryCancel := context.WithTimeout(ctx, time.Minute)
	defer queryCancel()

	// Query all posts
	posts, err := common.QueryPostsByAuthorDID(queryCtx, esClient, "posts", authorDID, logger)
	if err != nil {
		return fmt.Errorf("failed to query posts for account deletion (DID: %s): %w", authorDID, err)
	}
	logger.Debug("Found %d posts for account deletion (DID: %s)", len(posts), authorDID)

	// Process post deletions
	if err := processAccountDocDeletions(ctx, posts, esClient, authorDID, msg.GetTimeUs(), dryRun, logger); err != nil {
		return fmt.Errorf("failed to process post deletions for account (DID: %s): %w", authorDID, err)
	}
	*deletedCount += len(posts)

	// Query replies
	replies, err := common.QueryPostsByAuthorDID(queryCtx, esClient, "replies", authorDID, logger)
	if err != nil {
		return fmt.Errorf("failed to query replies for account deletion (DID: %s): %w", authorDID, err)
	}
	logger.Debug("Found %d replies for account deletion (DID: %s)", len(replies), authorDID)

	if err := processAccountDocDeletions(ctx, replies, esClient, authorDID, msg.GetTimeUs(), dryRun, logger); err != nil {
		return fmt.Errorf("failed to process reply deletions for account (DID: %s): %w", authorDID, err)
	}
	*deletedCount += len(replies)

	// Query all likes
	likes, err := common.QueryLikesByAuthorDID(queryCtx, esClient, "likes", authorDID, logger)
	if err != nil {
		return fmt.Errorf("failed to query likes for account deletion (DID: %s): %w", authorDID, err)
	}
	logger.Debug("Found %d likes for account deletion (DID: %s)", len(likes), authorDID)

	// Process like deletions
	if err := processAccountLikeDeletions(ctx, likes, esClient, authorDID, msg.GetTimeUs(), dryRun, logger); err != nil {
		return fmt.Errorf("failed to process like deletions for account (DID: %s): %w", authorDID, err)
	}
	*deletedCount += len(likes)

	logger.Debug("Completed account deletion for DID: %s (posts: %d, replies: %d, likes: %d)", authorDID, len(posts), len(replies), len(likes))
	return nil
}

// processAccountDocDeletions processes post/reply deletions in batches for account deletion
func processAccountDocDeletions(
	ctx context.Context,
	postAtURIs []string,
	esClient *elasticsearch.Client,
	authorDID string,
	timeUs int64,
	dryRun bool,
	logger *common.IngestLogger,
) error {
	const batchSize = 100

	now := time.Now().UTC()
	deletedAt := now
	if timeUs > 0 {
		deletedAt = time.Unix(0, timeUs*1000)
	}

	var tombstoneBatch []common.PostTombstoneDoc
	var deleteBatch []common.DeleteDoc

	for _, atURI := range postAtURIs {
		tombstoneBatch = append(tombstoneBatch, common.PostTombstoneDoc{
			AtURI:     atURI,
			AuthorDID: authorDID,
			DeletedAt: deletedAt.Format(time.RFC3339),
			IndexedAt: now.Format(time.RFC3339),
		})

		deleteBatch = append(deleteBatch, common.DeleteDoc{
			DocID:     atURI,
			AuthorDID: authorDID,
		})

		// Flush batch when full
		if len(tombstoneBatch) >= batchSize {
			if err := flushPostDeletionBatch(ctx, esClient, tombstoneBatch, deleteBatch, dryRun, logger); err != nil {
				return err
			}
			tombstoneBatch = tombstoneBatch[:0]
			deleteBatch = deleteBatch[:0]
		}
	}

	// Flush remaining
	if len(tombstoneBatch) > 0 {
		return flushPostDeletionBatch(ctx, esClient, tombstoneBatch, deleteBatch, dryRun, logger)
	}

	return nil
}

// processAccountLikeDeletions processes like deletions in batches for account deletion
func processAccountLikeDeletions(
	ctx context.Context,
	likes map[string]string,
	esClient *elasticsearch.Client,
	authorDID string,
	timeUs int64,
	dryRun bool,
	logger *common.IngestLogger,
) error {
	const batchSize = 100

	now := time.Now().UTC()
	deletedAt := now
	if timeUs > 0 {
		deletedAt = time.Unix(0, timeUs*1000)
	}

	var tombstoneBatch []common.LikeTombstoneDoc
	var deleteBatch []common.DeleteDoc

	for atURI, subjectURI := range likes {
		tombstoneBatch = append(tombstoneBatch, common.LikeTombstoneDoc{
			AtURI:      atURI,
			AuthorDID:  authorDID,
			SubjectURI: subjectURI,
			DeletedAt:  deletedAt.Format(time.RFC3339),
			IndexedAt:  now.Format(time.RFC3339),
		})

		deleteBatch = append(deleteBatch, common.DeleteDoc{
			DocID:     atURI,
			AuthorDID: authorDID,
		})

		// Flush batch when full
		if len(tombstoneBatch) >= batchSize {
			if err := flushLikeDeletionBatch(ctx, esClient, tombstoneBatch, deleteBatch, dryRun, logger); err != nil {
				return err
			}
			tombstoneBatch = tombstoneBatch[:0]
			deleteBatch = deleteBatch[:0]
		}
	}

	// Flush remaining
	if len(tombstoneBatch) > 0 {
		return flushLikeDeletionBatch(ctx, esClient, tombstoneBatch, deleteBatch, dryRun, logger)
	}

	return nil
}

// flushPostDeletionBatch indexes post tombstones and deletes posts
func flushPostDeletionBatch(
	ctx context.Context,
	esClient *elasticsearch.Client,
	tombstoneBatch []common.PostTombstoneDoc,
	deleteBatch []common.DeleteDoc,
	dryRun bool,
	logger *common.IngestLogger,
) error {
	batchCtx, cancelBatchCtx := context.WithTimeout(ctx, 30*time.Second)
	defer cancelBatchCtx()

	// Index tombstones to both post_tombstones and reply_tombstones
	var postTombstoneErr, replyTombstoneErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		postTombstoneErr = common.BulkIndexPostTombstones(batchCtx, esClient, "post_tombstones", tombstoneBatch, dryRun, logger)
	}()
	go func() {
		defer wg.Done()
		replyTombstoneErr = common.BulkIndexPostTombstones(batchCtx, esClient, "reply_tombstones", tombstoneBatch, dryRun, logger)
	}()
	wg.Wait()
	if postTombstoneErr != nil {
		return fmt.Errorf("failed to index tombstones to post_tombstones: %w", postTombstoneErr)
	}
	if replyTombstoneErr != nil {
		return fmt.Errorf("failed to index tombstones to reply_tombstones: %w", replyTombstoneErr)
	}

	// Then delete from both posts and replies
	var postsDeleteErr, repliesDeleteErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		postsDeleteErr = common.BulkDelete(batchCtx, esClient, "posts", deleteBatch, dryRun, logger)
	}()
	go func() {
		defer wg.Done()
		repliesDeleteErr = common.BulkDelete(batchCtx, esClient, "replies", deleteBatch, dryRun, logger)
	}()
	wg.Wait()
	if postsDeleteErr != nil {
		return fmt.Errorf("failed to delete from posts: %w", postsDeleteErr)
	}
	if repliesDeleteErr != nil {
		return fmt.Errorf("failed to delete from replies: %w", repliesDeleteErr)
	}

	return nil
}

// flushLikeDeletionBatch indexes like tombstones and deletes likes
func flushLikeDeletionBatch(
	ctx context.Context,
	esClient *elasticsearch.Client,
	tombstoneBatch []common.LikeTombstoneDoc,
	deleteBatch []common.DeleteDoc,
	dryRun bool,
	logger *common.IngestLogger,
) error {
	batchCtx, cancelBatchCtx := context.WithTimeout(ctx, 30*time.Second)
	defer cancelBatchCtx()

	// Index tombstones first
	if err := common.BulkIndexLikeTombstones(batchCtx, esClient, "like_tombstones", tombstoneBatch, dryRun, logger); err != nil {
		return fmt.Errorf("failed to bulk index like tombstones: %w", err)
	}

	// Then delete likes
	if err := common.BulkDelete(batchCtx, esClient, "likes", deleteBatch, dryRun, logger); err != nil {
		return fmt.Errorf("failed to bulk delete likes: %w", err)
	}

	return nil
}
