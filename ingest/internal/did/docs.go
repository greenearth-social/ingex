package did

import (
	"context"
	"time"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/language"
	"github.com/greenearth/ingest/internal/perspective"
)

// RequiredIndexFields are the mappings a destination index must have before
// DiD's scores may be written to it; see perspective.IndexMappingReady for what
// writing without them does.
//
// Kept apart from Perspective's list so that an index missing only these fields
// does not stop Perspective scoring too.
var RequiredIndexFields = map[string]string{
	"constructive_scores.toxicity":                      "float",
	"constructive_model_id":                             "keyword",
	"constructive_scored_at":                            "date",
	"combined_perspective_score":                        "float",
	"combined_perspective_score_metadata.model_id":      "keyword",
	"combined_perspective_score_metadata.data_complete": "boolean",
	"language": "keyword",
}

// AttachScores scores docs and sets their constructive fields and language in
// place. No-op when b is nil, or while the destination index is not known to map
// the fields.
//
// The language is set whether or not DiD answers, because the api needs it to
// decide whether to score a post that DiD missed here.
//
// It touches nothing but those fields, so it can run at the same
// time as perspective.AttachPerspectiveScores over the same docs. Call
// SelectCombinedScores once both are done.
//
// Fail-open: a post that could not be scored is left without the fields, so it
// still indexes and cmd/backfill_did can find it. A post with no text is
// stamped with no scores, because trying again will not help.
func AttachScores(ctx context.Context, b *BatchScorer, docs []common.PostDoc) (scored, unscorable, skipped, failed int) {
	if b == nil || !b.IndexReady() || len(docs) == 0 {
		return 0, 0, 0, 0
	}

	inputs := make([]ScoreInput, len(docs))
	for i := range docs {
		docs[i].Language = language.Detect(docs[i].Content)
		inputs[i] = ScoreInput{AtURI: docs[i].AtURI, Content: docs[i].Content}
	}

	results := b.Score(ctx, inputs)
	stamp := time.Now().UTC().Format(time.RFC3339)
	for i, result := range results {
		doc := &docs[i]
		switch result.Outcome {
		case OutcomeScored:
			doc.ConstructiveScores = result.Scores
			doc.ConstructiveModelID = result.ModelID
			doc.ConstructiveScoredAt = stamp
			scored++
		case OutcomeNoContent:
			doc.ConstructiveScoredAt = stamp
			unscorable++
		case OutcomeSkipped:
			skipped++
		case OutcomeFailed:
			failed++
		}
	}

	b.logger.Metric("posts.did.scored_count", float64(scored))
	b.logger.Metric("posts.did.unscorable_count", float64(unscorable))
	b.logger.Metric("posts.did.skipped_count", float64(skipped))
	b.logger.Metric("posts.did.failed_count", float64(failed))
	return scored, unscorable, skipped, failed
}

// CombinedScore computes the combined score from a full set of DiD attributes,
// with the metadata that says where it came from. Returns nils if any
// attribute is missing.
//
// The service offers a "combined" value of its own. We do not use it: its
// formula is not ours to pin, and this score has to stay comparable with the
// ones computed from Perspective's attributes.
func CombinedScore(scores map[string]float64, modelID string) (*float64, *common.CombinedPerspectiveScoreMetadata) {
	if _, missing := missingAttribute(scores); missing {
		return nil, nil
	}
	combined := perspective.PRCScore(scores)
	return &combined, &common.CombinedPerspectiveScoreMetadata{ModelID: modelID, DataComplete: true}
}

// SelectCombinedScores decides which scorer each doc's combined score comes
// from. Perspective's is already in place when it gave one.
//
// For English posts DiD's score replaces it, so that we see how DiD ranks before
// Perspective shuts down on 2026-12-31. Perspective's stays only if DiD did not
// answer.
//
// For other languages Perspective's is kept if it gave one. DiD is much less
// reliable there, so the api ranks a post with DiD's score as if it had none,
// going by its language, and replacing Perspective's would lose a usable score.
// Usually there is nothing to keep, because Perspective returns only four of the
// fifteen attributes for these posts. They get DiD's score, for study.
//
// Returns how many docs took DiD's score.
func SelectCombinedScores(docs []common.PostDoc) int {
	taken := 0
	for i := range docs {
		doc := &docs[i]
		if doc.CombinedPerspectiveScore != nil && doc.Language != language.English {
			continue
		}
		combined, metadata := CombinedScore(doc.ConstructiveScores, doc.ConstructiveModelID)
		if combined == nil {
			continue
		}
		doc.CombinedPerspectiveScore = combined
		doc.CombinedPerspectiveScoreMetadata = metadata
		taken++
	}
	return taken
}
