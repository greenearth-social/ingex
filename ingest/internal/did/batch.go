package did

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/perspective"
)

// ScoreInput is a single post to score.
type ScoreInput struct {
	AtURI   string // correlation ID
	Content string
}

// Outcome classifies what happened to one input.
type Outcome int

const (
	// OutcomeScored means Scores holds every attribute.
	OutcomeScored Outcome = iota
	// OutcomeNoContent means the post has no text. Permanent, so the post is
	// stamped: without a stamp a backfill would revisit it forever.
	OutcomeNoContent
	// OutcomeSkipped means no answer was sought or waited for: the scoring
	// budget ran out, or the service has stopped answering. Leaves the post
	// unstamped so a backfill picks it up.
	OutcomeSkipped
	// OutcomeFailed means the request was made and errored. Also leaves the
	// post unstamped.
	OutcomeFailed
)

// ScoreResult is the outcome for a single input, in input order.
type ScoreResult struct {
	AtURI   string
	Outcome Outcome
	Scores  map[string]float64 // raw attribute scores, keyed by storage key
	ModelID string             // set with Scores
	Err     error
}

// BatchConfig sizes a BatchScorer.
type BatchConfig struct {
	// TextsPerSecond and Burst are this process's share of the account's limit,
	// which counts texts and is shared by every environment and service using
	// the key. Burst is raised to ChunkSize if it is lower.
	TextsPerSecond int
	Burst          int
	ChunkSize      int // texts per request; must not exceed the plan's batch size
	MaxConcurrency int // requests in flight at once
}

// BatchScorer fans chunks of posts out to the service with bounded concurrency,
// behind a rate limiter counted in texts. Failures isolate per chunk.
type BatchScorer struct {
	client  *Client
	config  BatchConfig
	limiter *rate.Limiter
	logger  *common.IngestLogger

	// indexReady gates scoring on the destination index mapping the
	// constructive fields. Starts closed. See RequiredIndexFields.
	indexReady atomic.Bool
}

// NewBatchScorer creates a BatchScorer.
func NewBatchScorer(client *Client, config BatchConfig, logger *common.IngestLogger) *BatchScorer {
	config.TextsPerSecond = max(config.TextsPerSecond, 1)
	config.ChunkSize = max(config.ChunkSize, 1)
	config.MaxConcurrency = max(config.MaxConcurrency, 1)
	config.Burst = max(config.Burst, config.ChunkSize)
	return &BatchScorer{
		client:  client,
		config:  config,
		limiter: rate.NewLimiter(rate.Limit(config.TextsPerSecond), config.Burst),
		logger:  logger,
	}
}

// SetIndexReady opens or closes the mapping gate. Safe to call concurrently
// with scoring.
func (b *BatchScorer) SetIndexReady(ready bool) { b.indexReady.Store(ready) }

// IndexReady reports whether the mapping gate is open.
func (b *BatchScorer) IndexReady() bool { return b.indexReady.Load() }

// Score scores every input, returning results in input order. It never returns
// an error: failures are reported per post in Outcome and Err.
func (b *BatchScorer) Score(ctx context.Context, inputs []ScoreInput) []ScoreResult {
	results := make([]ScoreResult, len(inputs))
	if len(inputs) == 0 {
		return results
	}

	start := time.Now()
	ctx, cancel := perspective.WithScoringBudget(ctx)
	defer cancel()

	// Posts with no text are settled here, so requests carry only real work.
	var pending []int
	for i, input := range inputs {
		results[i].AtURI = input.AtURI
		if strings.TrimSpace(input.Content) == "" {
			results[i].Outcome = OutcomeNoContent
			continue
		}
		pending = append(pending, i)
	}

	var group errgroup.Group
	group.SetLimit(b.config.MaxConcurrency)
	for from := 0; from < len(pending); from += b.config.ChunkSize {
		chunk := pending[from:min(from+b.config.ChunkSize, len(pending))]
		group.Go(func() error {
			b.scoreChunk(ctx, inputs, results, chunk)
			// Always nil: one chunk's failure never cancels the rest.
			return nil
		})
	}
	_ = group.Wait()

	b.logger.Metric("did.batch.duration_ms", float64(time.Since(start).Milliseconds()))
	return results
}

// scoreChunk scores the inputs at the given indexes, writing to the same
// indexes of results.
func (b *BatchScorer) scoreChunk(ctx context.Context, inputs []ScoreInput, results []ScoreResult, indexes []int) {
	texts := make([]string, len(indexes))
	for i, index := range indexes {
		texts[i] = inputs[index].Content
	}

	scores, model, err := b.request(ctx, texts)
	if err == nil {
		b.logger.Metric("did.score_count", float64(len(indexes)))
		for i, index := range indexes {
			results[index].Outcome = OutcomeScored
			results[index].Scores = scores[i]
			results[index].ModelID = model
		}
		return
	}

	outcome := OutcomeFailed
	metric := "did.score.failed_count"
	switch {
	case errors.Is(err, common.ErrCircuitOpen):
		outcome, metric = OutcomeSkipped, "did.score.unavailable_count"
	case errors.Is(err, errOverBudget), ctx.Err() != nil:
		outcome, metric = OutcomeSkipped, "did.score.skipped_count"
	default:
		b.logger.Error("DiD scoring failed for %d posts: %v", len(indexes), err)
	}
	b.logger.Metric(metric, float64(len(indexes)))
	for _, index := range indexes {
		results[index].Outcome = outcome
		results[index].Err = err
	}
}

// errOverBudget means the rate limiter could not admit the chunk before the
// scoring budget ends.
var errOverBudget = errors.New("did: no rate limit slot within the scoring budget")

func (b *BatchScorer) request(ctx context.Context, texts []string) ([]map[string]float64, string, error) {
	if b.client.Unavailable() {
		return nil, "", common.ErrCircuitOpen
	}

	waitStart := time.Now()
	// Fails at once, taking nothing, if the wait would outlast ctx.
	if err := b.limiter.WaitN(ctx, len(texts)); err != nil {
		return nil, "", errors.Join(errOverBudget, err)
	}
	// Rising waits mean our share of the limit is becoming the bottleneck, and
	// show up well before anything is skipped.
	if waited := time.Since(waitStart); waited > time.Millisecond {
		b.logger.Metric("did.rate_limit.wait_ms", float64(waited.Milliseconds()))
	}
	return b.client.Score(ctx, texts)
}
