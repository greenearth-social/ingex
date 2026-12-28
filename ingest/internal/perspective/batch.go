package perspective

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/greenearth/ingest/internal/common"
)

// ScoreInput is a single post to score.
type ScoreInput struct {
	AtURI   string // correlation ID
	Content string
}

// Outcome classifies what happened to one input, so callers can tell the three
// cases apart that all look like "no score" from the outside.
type Outcome int

const (
	// OutcomeScored means Scores and Combined are populated.
	OutcomeScored Outcome = iota
	// OutcomeUnsupportedLanguage means the API declined to score the text.
	// Expected, and permanent: re-submitting the same text will not help, so
	// the document is still stamped with perspective_scored_at.
	OutcomeUnsupportedLanguage
	// OutcomeNoContent means the post has no text to score — an image- or
	// video-only post. Permanent in the same way an unsupported language is,
	// and stamped for the same reason: without a stamp these posts stay in
	// the backfill's scan forever, and since they sort oldest-first they
	// crowd out the posts that actually need scoring.
	OutcomeNoContent
	// OutcomeSkipped means no answer was sought or waited for: the quota policy
	// refused a slot, the scoring budget ran out, or the API has stopped
	// answering. Leaves the document unstamped so a backfill picks it up.
	OutcomeSkipped
	// OutcomeFailed means the request was made and errored. Also leaves the
	// document unstamped.
	OutcomeFailed
	// OutcomePartiallyScored means the full request was declined for its
	// language and the MultilingualAttributes retry succeeded. Scores holds
	// those attributes only and Combined is unset: the PRC score is not
	// defined over a subset, and approximating it would rank posts by language.
	// Stamped like an unsupported language — re-submitting will not help.
	OutcomePartiallyScored
)

// ScoreResult is the outcome for a single input, in input order.
type ScoreResult struct {
	AtURI    string
	Outcome  Outcome
	Scores   map[string]float64 // raw attribute scores, keyed by storage key
	Combined float64            // PRC score in ScoreBounds; OutcomeScored only
	Err      error
}

// BatchScorer fans requests out over a set of posts with bounded concurrency,
// behind the shared-quota rate limiter.
//
// Perspective has no batch endpoint, so this is one HTTP request per post —
// unlike internal/inference, where a chunk is a single call. Concurrency and
// the rate limit therefore both apply per post, and failures isolate per post
// rather than per chunk.
type BatchScorer struct {
	client         *Client
	limiter        *limiter
	maxConcurrency int
	logger         *common.IngestLogger

	// indexReady gates scoring on the destination index mapping the
	// Perspective fields explicitly. It starts closed: a scorer does not know
	// which index its results are bound for, so the caller that does has to
	// say so. See IndexMappingReady for why writing into an index without
	// those mappings is worse than not writing at all.
	indexReady atomic.Bool
}

// SetIndexReady opens or closes the mapping gate. Safe to call from a
// different goroutine than the one scoring — megastream re-evaluates it on a
// ticker, so the gate opens by itself when the period index rolls over.
func (b *BatchScorer) SetIndexReady(ready bool) {
	b.indexReady.Store(ready)
}

// IndexReady reports whether the mapping gate is open.
func (b *BatchScorer) IndexReady() bool {
	return b.indexReady.Load()
}

// NewBatchScorer creates a BatchScorer. qps is this process's share of the
// Perspective quota, which is shared with the api's serving path.
func NewBatchScorer(client *Client, qps, maxConcurrency int, policy QuotaPolicy, logger *common.IngestLogger) *BatchScorer {
	if maxConcurrency <= 0 {
		maxConcurrency = 1
	}
	return &BatchScorer{
		client:         client,
		limiter:        newLimiter(qps, perspectiveBurst, policy, logger),
		maxConcurrency: maxConcurrency,
		logger:         logger,
	}
}

// Score scores every input, returning results in input order.
//
// It never returns an error: per-post failures are reported in the result's
// Outcome and Err. Scoring is advisory, and a Perspective outage must not stop
// posts reaching Elasticsearch.
func (b *BatchScorer) Score(ctx context.Context, inputs []ScoreInput) []ScoreResult {
	results := make([]ScoreResult, len(inputs))
	if len(inputs) == 0 {
		return results
	}

	start := time.Now()

	ctx, cancel := WithScoringBudget(ctx)
	defer cancel()

	var group errgroup.Group
	group.SetLimit(b.maxConcurrency)

	for i, input := range inputs {
		group.Go(func() error {
			results[i] = b.scoreOne(ctx, input)
			// Always nil: one post's failure never cancels the rest.
			return nil
		})
	}
	_ = group.Wait()

	b.logger.Metric("perspective.batch.duration_ms", float64(time.Since(start).Milliseconds()))
	return results
}

func (b *BatchScorer) scoreOne(ctx context.Context, input ScoreInput) ScoreResult {
	result := ScoreResult{AtURI: input.AtURI}

	if strings.TrimSpace(input.Content) == "" {
		result.Outcome = OutcomeNoContent
		return result
	}

	// Checked before the limiter as well as in the client, so an outage does
	// not leave a batch queueing for slots it has no use for.
	if b.client.Unavailable() {
		result.Outcome = OutcomeSkipped
		result.Err = common.ErrCircuitOpen
		b.logger.Metric("perspective.score.unavailable_count", 1)
		return result
	}

	if err := b.limiter.acquire(ctx); err != nil {
		result.Outcome = OutcomeSkipped
		result.Err = err
		return result
	}

	scores, err := b.client.Score(ctx, input.Content)
	switch {
	case err == nil:
		result.Outcome = OutcomeScored
		result.Scores = scores
		result.Combined = PRCScore(scores)
		b.logger.Metric("perspective.score_count", 1)
	case errors.Is(err, ErrLanguageNotSupported):
		b.logger.Metric("perspective.score.unsupported_language_count", 1)
		b.scoreMultilingual(ctx, input, &result)
	case errors.Is(err, common.ErrCircuitOpen):
		result.Outcome = OutcomeSkipped
		result.Err = err
		b.logger.Metric("perspective.score.unavailable_count", 1)
	case ctx.Err() != nil:
		// The scoring budget ran out with this request in flight. That is the
		// same event as a post that never got a slot, not an API fault, and
		// classifying it as failed would make failed.count mean two things.
		result.Outcome = OutcomeSkipped
		result.Err = err
	default:
		result.Outcome = OutcomeFailed
		result.Err = err
		b.logger.Metric("perspective.score.failed_count", 1)
		b.logger.Debug("Perspective scoring failed for %s: %v", input.AtURI, err)
	}
	return result
}

// scoreMultilingual retries a post the API declined for its language, asking
// only for MultilingualAttributes. It costs a second request, and takes a
// second limiter slot for it: roughly a third to a half of Bluesky is not
// English, so these retries are a real share of ingest's quota slice.
//
// Anything short of success leaves the post OutcomeUnsupportedLanguage, which
// is exactly how it was stamped before this retry existed. That includes a
// refused slot or a failed request, which would otherwise be left unstamped for
// the backfill — but the backfill would repeat the full request first, spending
// a call it already knows will be declined, to recover a score that does not
// feed ranking. Not worth it for a path that fails tens of times a day.
func (b *BatchScorer) scoreMultilingual(ctx context.Context, input ScoreInput, result *ScoreResult) {
	result.Outcome = OutcomeUnsupportedLanguage

	if err := b.limiter.acquire(ctx); err != nil {
		b.logger.Metric("perspective.score.multilingual_skipped_count", 1)
		return
	}

	scores, err := b.client.ScoreMultilingual(ctx, input.Content)
	switch {
	case err == nil:
		result.Outcome = OutcomePartiallyScored
		result.Scores = scores
		b.logger.Metric("perspective.score.multilingual_count", 1)
	case errors.Is(err, ErrLanguageNotSupported):
		b.logger.Metric("perspective.score.multilingual_unsupported_count", 1)
	case errors.Is(err, common.ErrCircuitOpen), ctx.Err() != nil:
		b.logger.Metric("perspective.score.multilingual_skipped_count", 1)
	default:
		b.logger.Metric("perspective.score.multilingual_failed_count", 1)
		b.logger.Debug("Perspective multilingual scoring failed for %s: %v", input.AtURI, err)
	}
}

// scoringBudgetFraction is how much of a batch's remaining time a scorer may
// spend. The rest belongs to the Elasticsearch write, which runs after
// enrich.Wait() on the same context in indexDocuments -- so an unbounded
// scoring wait does not merely delay scoring, it eats the deadline the
// bulk index needs and a timed-out BulkIndex drops the batch's posts entirely.
// Scores are advisory; the posts are not.
const scoringBudgetFraction = 2

// WithScoringBudget caps scoring at a fraction of the caller's remaining time.
// Shared with internal/did, which runs alongside this scorer under the same
// batch deadline.
//
// Derived from the parent rather than a constant so it tracks the batch timeout
// in dispatchIndexPosts instead of having to be kept in step with it by hand.
//
// A context with no deadline is left alone: that is cmd/backfill_perspective,
// which is the thing that repairs what this sheds and must not shed in turn.
func WithScoringBudget(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return ctx, func() {}
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, remaining/scoringBudgetFraction)
}
