package perspective

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/elastic/go-elasticsearch/v9"

	"github.com/greenearth/ingest/internal/common"
)

// BackfillConfig parameterises a backfill pass.
type BackfillConfig struct {
	// SourceIndex is scanned for unscored posts, normally posts_recent.
	SourceIndex string
	// Window bounds the scan to posts created within this age. Zero scans the
	// whole index.
	Window time.Duration
	// PageSize is the search_after page size. Zero means 500.
	PageSize int
	// MaxPosts caps how many posts a single run will score. Zero means no cap.
	MaxPosts int
	// Now is the reference time for the window. Zero means time.Now().
	Now time.Time
}

// BackfillStats reports what a backfill pass did.
type BackfillStats struct {
	Scanned int
	Scored  int
	// PartiallyScored counts non-English posts written with the multilingual
	// attribute scores and no combined score.
	PartiallyScored int
	// Unscorable counts posts stamped but not scored: no text, or a language
	// the API declines to rate. They are written, so they leave the scan.
	Unscorable int
	Skipped    int
	Failed     int
	Updated    int
	Pages      int
}

// Backfill scores posts that have never been submitted to the Perspective API.
//
// It exists because scoring at ingest only ever covers posts ingested after the
// feature shipped, and because posts are left unscored whenever the quota
// policy is "skip" or a request fails. Both leave gaps that the api would
// otherwise paper over by scoring live, one feed request at a time, forever.
//
// The pass is resumable and safe to re-run: writes are keyed by at_uri, and the
// scan selects on the absence of perspective_scored_at, so posts scored by an
// earlier run are not revisited.
//
// It shares the scorer — and therefore the rate limiter — with everything else
// in the process, so a backfill cannot outrun the quota slice ingest was given.
// MaxPosts is the blunter protection: a backfill over a large window would
// otherwise run for hours, and being able to bound one run makes it something
// you can try.
func Backfill(
	ctx context.Context,
	client *elasticsearch.Client,
	logger *common.IngestLogger,
	scorer *BatchScorer,
	cfg BackfillConfig,
	dryRun bool,
) (BackfillStats, error) {
	var stats BackfillStats

	now := cfg.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}

	scan := common.UnscoredQuery{
		Index:      cfg.SourceIndex,
		StampField: "perspective_scored_at",
		TimeField:  "created_at",
	}
	if cfg.Window > 0 {
		scan.Since = now.Add(-cfg.Window).UTC().Format(time.RFC3339)
	}

	scanned, err := common.ScanUnscoredPosts(ctx, client, logger, scan, cfg.PageSize, cfg.MaxPosts,
		func(posts []common.UnscoredPost) error {
			return backfillPage(ctx, client, logger, scorer, posts, &stats, dryRun)
		})
	stats.Scanned, stats.Pages = scanned.Scanned, scanned.Pages
	return stats, err
}

// backfillPage scores one page of posts and writes the results, adding to stats.
func backfillPage(
	ctx context.Context,
	client *elasticsearch.Client,
	logger *common.IngestLogger,
	scorer *BatchScorer,
	posts []common.UnscoredPost,
	stats *BackfillStats,
	dryRun bool,
) error {
	inputs := make([]ScoreInput, len(posts))
	// The write has to go to the concrete index the document lives in, not
	// to cfg.SourceIndex — that is normally the posts_recent alias, and an
	// update addressed to an alias lands on its write index, which for any
	// document outside the current period is the wrong one. Keyed by AT-URI
	// rather than by position so it does not depend on Score preserving
	// input order; URIs are unique within a page.
	indexByURI := make(map[string]string, len(posts))
	for i, post := range posts {
		inputs[i] = ScoreInput{AtURI: post.AtURI, Content: post.Content}
		indexByURI[post.AtURI] = post.Index
	}

	apiDown := false
	scoredAt := time.Now().UTC().Format(time.RFC3339)
	updates := make([]common.PerspectiveUpdate, 0, len(posts))
	for _, result := range scorer.Score(ctx, inputs) {
		switch result.Outcome {
		case OutcomeScored:
			combined := result.Combined
			updates = append(updates, common.PerspectiveUpdate{
				Index:         indexByURI[result.AtURI],
				AtURI:         result.AtURI,
				Scores:        result.Scores,
				CombinedScore: &combined,
				ScoredAt:      scoredAt,
			})
			stats.Scored++
		case OutcomePartiallyScored:
			updates = append(updates, common.PerspectiveUpdate{
				Index:    indexByURI[result.AtURI],
				AtURI:    result.AtURI,
				Scores:   result.Scores,
				ScoredAt: scoredAt,
			})
			stats.PartiallyScored++
		case OutcomeUnsupportedLanguage, OutcomeNoContent:
			updates = append(updates, common.PerspectiveUpdate{
				Index:    indexByURI[result.AtURI],
				AtURI:    result.AtURI,
				ScoredAt: scoredAt,
			})
			stats.Unscorable++
		case OutcomeSkipped:
			stats.Skipped++
			apiDown = apiDown || errors.Is(result.Err, common.ErrCircuitOpen)
		case OutcomeFailed:
			stats.Failed++
		}
	}

	updated, err := common.BulkUpdatePerspectiveScores(ctx, client, updates, dryRun, logger)
	if err != nil {
		return fmt.Errorf("write perspective scores: %w", err)
	}
	stats.Updated += updated

	logger.Debug("Backfill so far: %d scored, %d partially scored, %d unscorable, %d skipped, %d failed, %d written",
		stats.Scored, stats.PartiallyScored, stats.Unscorable, stats.Skipped, stats.Failed, stats.Updated)

	// Carrying on would page through the rest of the index scoring nothing.
	if apiDown {
		return fmt.Errorf("perspective has stopped answering; re-run once it is back: %w", common.ErrCircuitOpen)
	}
	return nil
}
