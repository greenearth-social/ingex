package perspective

import (
	"context"
	"time"

	"github.com/greenearth/ingest/internal/common"
)

// AttachPerspectiveScores scores docs and sets their perspective fields in
// place. No-op when b is nil, which is how the kill switch is expressed.
//
// Fail-open, like inference.AttachPostTowerEmbeddings: a post whose scoring
// failed, or which the quota policy refused a slot, is left with no
// perspective fields at all, so it still indexes, the api falls back to
// scoring it live, and cmd/backfill_perspective can pick it up later.
//
// Posts Perspective cannot score — no text at all, or a language the API
// declines to rate — are stamped with perspective_scored_at and no score.
// Non-English posts that the MultilingualAttributes retry could rate are
// stamped the same way, with those raw scores attached but no combined score. The
// combined score set here does not last: did.SelectCombinedScores replaces it
// with one from DiD's attributes. That
// distinction is what makes both the backfill and the api converge: an
// unstamped post is retried forever, even when Perspective cannot score it.
// The stamp stops Perspective retries only; it does not decide backup scoring.
//
// Also a no-op while the destination index has not been confirmed to map the
// Perspective fields — see IndexMappingReady. That case is indistinguishable
// from the kill switch on purpose: no fields written, posts indexed as before,
// the api scores them live, and the backfill can collect them later.
//
// Returns per-outcome counts for the caller to log.
func AttachPerspectiveScores(ctx context.Context, b *BatchScorer, docs []common.PostDoc) (scored, partial, unscorable, skipped, failed int) {
	if b == nil || !b.IndexReady() || len(docs) == 0 {
		return 0, 0, 0, 0, 0
	}

	inputs := make([]ScoreInput, len(docs))
	for i := range docs {
		doc := &docs[i] // not a copy, which would read fields DiD's step is writing
		inputs[i] = ScoreInput{AtURI: doc.AtURI, Content: doc.Content}
	}

	results := b.Score(ctx, inputs)
	if len(results) != len(docs) {
		// Score contracts to return exactly one result per input, in order,
		// and the fields below are attached by position. If that ever stopped
		// holding, every post in the batch would silently receive some other
		// post's toxicity score — far worse than no score at all.
		b.logger.Error("Perspective returned %d results for %d posts; skipping the batch", len(results), len(docs))
		return 0, 0, 0, 0, len(docs)
	}

	now := time.Now().UTC().Format(time.RFC3339)
	for i := range docs {
		doc := &docs[i]
		switch results[i].Outcome {
		case OutcomeScored:
			combined := results[i].Combined
			doc.PerspectiveScores = results[i].Scores
			doc.CombinedPerspectiveScore = &combined
			doc.CombinedPerspectiveScoreMetadata = &common.CombinedPerspectiveScoreMetadata{
				ModelID:      "perspective",
				DataComplete: true,
			}
			doc.PerspectiveScoredAt = now
			scored++
		case OutcomePartiallyScored:
			doc.PerspectiveScores = results[i].Scores
			doc.PerspectiveScoredAt = now
			partial++
		case OutcomeUnsupportedLanguage, OutcomeNoContent:
			// Stamped but unscored by Perspective: neither the Perspective
			// backfill nor the api should ask Perspective about it again.
			doc.PerspectiveScoredAt = now
			unscorable++
		case OutcomeSkipped:
			skipped++
		case OutcomeFailed:
			failed++
		}
	}

	b.logger.Metric("posts.perspective.scored_count", float64(scored))
	b.logger.Metric("posts.perspective.partially_scored_count", float64(partial))
	b.logger.Metric("posts.perspective.unscorable_count", float64(unscorable))
	b.logger.Metric("posts.perspective.skipped_count", float64(skipped))
	b.logger.Metric("posts.perspective.failed_count", float64(failed))

	return scored, partial, unscorable, skipped, failed
}
