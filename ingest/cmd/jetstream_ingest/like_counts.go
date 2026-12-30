package main

import (
	"context"
	"sync"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/greenearth/ingest/internal/common"
)

// writeLikeCounts applies like-count deltas to posts and replies — a subject
// is one or the other, and the update 404s harmlessly in the index that lacks
// it — then records the new counts and promotes posts that crossed the quality
// threshold. Failures are logged, not returned: like counts and the quality
// corpus are derived data, and must never stall like ingestion.
func writeLikeCounts(ctx context.Context, esClient *elasticsearch.Client, updates []common.LikeCountUpdate, coalescer *common.LikeCountCoalescer, qualityCfg *common.QualityPromotionConfig, dryRun bool, logger *common.IngestLogger) {
	if len(updates) == 0 {
		return
	}
	logger.Metric("like_counts.written_count", float64(len(updates)))

	var wg sync.WaitGroup
	var replyResults []common.LikeCountResult
	wg.Add(1)
	go func() {
		defer wg.Done()
		var err error
		if replyResults, err = common.BulkUpdateLikeCountsWithResults(ctx, esClient, "replies", updates, dryRun, logger); err != nil {
			logger.Error("Failed to update like counts in replies: %v", err)
		}
	}()
	postResults, err := common.BulkUpdateLikeCountsWithResults(ctx, esClient, "posts", updates, dryRun, logger)
	if err != nil {
		logger.Error("Failed to update like counts in posts: %v", err)
	}
	wg.Wait()

	coalescer.Observe(postResults)
	coalescer.Observe(replyResults)

	if err == nil && qualityCfg != nil && len(postResults) > 0 {
		if _, perr := common.PromoteQualityPosts(ctx, esClient, logger, *qualityCfg, postResults, dryRun); perr != nil {
			logger.Error("Failed to promote posts to the quality corpus: %v", perr)
		}
	}
}

// shutdownFlushConcurrency is how many chunks the final flush writes at once.
//
// The final flush has to fit in the drain (ingestionLeaseTiming.drain, 5s),
// which Cloud Run's 10s SIGTERM-to-SIGKILL window does not let us lengthen. In
// prod it holds up to ~25 000 posts — 250 chunks — and a chunk takes ~50ms
// (p95 ~160ms), so written one at a time it needed 10-25s and was cancelled at
// the deadline, losing the rest on every deploy. Ten at a time is about 2.5s at that worst case. It matches
// numWorkers, whose writes have all finished by then, so it replaces their
// load on Elasticsearch rather than adding to it.
//
// Periodic flushes stay sequential: they are not racing anything, and
// spreading them out keeps their re-indexing off ES's peak.
const shutdownFlushConcurrency = 10

// flushLikeCounts writes every like-count delta the coalescer is holding, in
// chunks, concurrency at a time.
//
// stopCtx ends the flush: no further chunk is sent once it is done, and every
// unsent update goes back to the coalescer (Hold) for the next flush. writeCtx
// bounds the requests themselves. They are separate so the periodic flush can
// stop at SIGTERM without cancelling the chunk it already sent — a cancelled
// bulk update may or may not have been applied, so it can be neither retried
// nor counted as lost — and leave the remainder to the final flush.
func flushLikeCounts(stopCtx, writeCtx context.Context, esClient *elasticsearch.Client, coalescer *common.LikeCountCoalescer, qualityCfg *common.QualityPromotionConfig, concurrency int, dryRun bool, logger *common.IngestLogger) {
	updates := coalescer.Drain()
	_, cached := coalescer.Stats()
	logger.Metric("like_counts.cached_count", float64(cached))
	// Chunked to the size of a worker batch (100 likes), so one flush can't
	// build a request big enough to time out.
	const chunk = 100

	chunks := make(chan []common.LikeCountUpdate)
	var wg sync.WaitGroup
	for range max(concurrency, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range chunks {
				writeLikeCounts(writeCtx, esClient, c, coalescer, qualityCfg, dryRun, logger)
			}
		}()
	}
	sent := 0
	// Checked before every send: a select with both cases ready picks at
	// random, and would keep sending after stopCtx is done.
	for sent < len(updates) && stopCtx.Err() == nil {
		end := min(sent+chunk, len(updates))
		select {
		case chunks <- updates[sent:end]:
			sent = end
		case <-stopCtx.Done():
		}
	}
	close(chunks)
	wg.Wait()

	logger.Metric("like_counts.flushed_count", float64(sent))
	if unsent := updates[sent:]; len(unsent) > 0 {
		coalescer.Hold(unsent)
		logger.Info("Like-count flush stopped after %d of %d posts; holding the rest", sent, len(updates))
		return
	}
	logger.Info("Flushed held like counts for %d posts (%d counts cached)", len(updates), cached)
}
