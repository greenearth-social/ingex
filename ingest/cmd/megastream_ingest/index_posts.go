package main

import (
	"context"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/did"
	"github.com/greenearth/ingest/internal/inference"
	"github.com/greenearth/ingest/internal/perspective"
)

type postFlushResult struct {
	count   int
	lastMsg common.MegaStreamMessage
}

type pendingPostFlush struct {
	ch        <-chan postFlushResult
	cancelCtx context.CancelFunc
}

func drainPendingFlush(pending *pendingPostFlush) (int, common.MegaStreamMessage) {
	r := <-pending.ch
	pending.cancelCtx()
	return r.count, r.lastMsg
}

func dispatchIndexPosts(msgs []common.MegaStreamMessage, esClient *elasticsearch.Client, embedder *inference.BatchEmbedder, scorer *perspective.BatchScorer, didScorer *did.BatchScorer, dryRun bool, logger *common.IngestLogger) *pendingPostFlush {
	batchCtx, cancelBatchCtx := context.WithTimeout(context.Background(), 30*time.Second) //nolint:gosec // G118: cancelBatchCtx is stored in pendingPostFlush.cancelCtx and called by drainPendingFlush
	ch := make(chan postFlushResult, 1)
	var lastMsg common.MegaStreamMessage
	if len(msgs) > 0 {
		lastMsg = msgs[len(msgs)-1]
	}
	go func() {
		count := indexDocuments(batchCtx, msgs, esClient, embedder, scorer, didScorer, dryRun, logger, "async batch")
		ch <- postFlushResult{count: count, lastMsg: lastMsg}
	}()
	return &pendingPostFlush{ch: ch, cancelCtx: cancelBatchCtx}
}

// indexDocuments creates Elasticsearch documents from messages and indexes them
// concurrently — posts and replies are routed to their respective indices in parallel goroutines.
// Post-tower embeddings, Perspective scores and DiD scores are attached to posts before indexing.
// Like counts start at 0 and are incremented by jetstream when likes arrive.
// Returns the number of documents successfully indexed.
func indexDocuments(ctx context.Context, msgs []common.MegaStreamMessage, esClient *elasticsearch.Client, embedder *inference.BatchEmbedder, scorer *perspective.BatchScorer, didScorer *did.BatchScorer, dryRun bool, logger *common.IngestLogger, batchContext string) int {
	if len(msgs) == 0 {
		return 0
	}

	postsBatch := make([]common.PostDoc, 0, len(msgs))
	repliesBatch := make([]common.ReplyDoc, 0)

	for _, m := range msgs {
		if m.GetThreadParentPost() != "" || m.GetThreadRootPost() != "" {
			repliesBatch = append(repliesBatch, common.CreateReplyDoc(m, 0))
		} else {
			postsBatch = append(postsBatch, common.CreatePostDoc(m, 0))
		}
	}

	// The enrichments hit different services and share no state, so running
	// them concurrently costs the batch the slowest one rather than their sum.
	// They write disjoint fields of the same PostDoc slice, which is safe: none
	// resizes it or touches another's fields. Copying a whole PostDoc counts as
	// touching them all, so each works through a pointer.
	var enrich sync.WaitGroup
	enrich.Add(3)
	go func() {
		defer enrich.Done()
		inference.AttachPostTowerEmbeddings(ctx, embedder, postsBatch)
	}()
	go func() {
		defer enrich.Done()
		scored, partial, unscorable, skipped, failed := perspective.AttachPerspectiveScores(ctx, scorer, postsBatch)
		if scorer != nil {
			logger.Debug("[%s] Perspective: %d scored, %d partially scored, %d unscorable, %d skipped, %d failed",
				batchContext, scored, partial, unscorable, skipped, failed)
		}
	}()
	go func() {
		defer enrich.Done()
		scored, unscorable, skipped, failed := did.AttachScores(ctx, didScorer, postsBatch)
		if didScorer != nil {
			logger.Debug("[%s] DiD: %d scored, %d unscorable, %d skipped, %d failed",
				batchContext, scored, unscorable, skipped, failed)
		}
	}()
	enrich.Wait()

	// Needs both scorers' results, so it cannot move into either of them.
	if combined := did.SelectCombinedScores(postsBatch); combined > 0 {
		logger.Metric("posts.combined_score.did_count", float64(combined))
	}

	var (
		postsIndexed   int
		repliesIndexed int
		wg             sync.WaitGroup
	)

	if len(postsBatch) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := common.BulkIndex(ctx, esClient, "posts", postsBatch, dryRun, logger); err != nil {
				logger.Error("[%s] Failed to bulk index posts: %v", batchContext, err)
			} else {
				postsIndexed = len(postsBatch)
			}
		}()
	}

	if len(repliesBatch) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := common.BulkIndex(ctx, esClient, "replies", repliesBatch, dryRun, logger); err != nil {
				logger.Error("[%s] Failed to bulk index replies: %v", batchContext, err)
			} else {
				repliesIndexed = len(repliesBatch)
			}
		}()
	}

	wg.Wait()
	return postsIndexed + repliesIndexed
}

// flushPostDeletes writes a batch's tombstones, then deletes its posts. A
// delete event does not say whether it was a post or a reply, so both go to
// both indices.
//
// Unlike flushPostDeletionBatch, it only logs failures: the posts are deleted
// even when writing their tombstones failed.
func flushPostDeletes(ctx context.Context, esClient *elasticsearch.Client, tombstoneBatch []common.PostTombstoneDoc, deleteBatch []common.DeleteDoc, dryRun bool, logger *common.IngestLogger) {
	var wg sync.WaitGroup
	wg.Add(2)
	go common.BulkIndexWorker(&wg, ctx, esClient, "post_tombstones", tombstoneBatch, dryRun, logger, common.BulkIndexPostTombstones, "index tombstones to")
	go common.BulkIndexWorker(&wg, ctx, esClient, "reply_tombstones", tombstoneBatch, dryRun, logger, common.BulkIndexPostTombstones, "index tombstones to")
	wg.Wait()
	wg.Add(2)
	go common.BulkIndexWorker(&wg, ctx, esClient, "posts", deleteBatch, dryRun, logger, common.BulkDelete, "delete from")
	go common.BulkIndexWorker(&wg, ctx, esClient, "replies", deleteBatch, dryRun, logger, common.BulkDelete, "delete from")
	wg.Wait()
}
