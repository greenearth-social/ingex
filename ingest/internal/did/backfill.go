package did

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/elastic/go-elasticsearch/v9"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/language"
)

// BackfillConfig parameterises a backfill pass.
type BackfillConfig struct {
	// SourceIndex is scanned for unscored posts, normally posts_recent.
	SourceIndex string
	// Since and Until bound the scan by when posts were indexed, which is when
	// DiD should have scored them. A zero Until means no upper bound.
	Since, Until time.Time
	PageSize     int // zero means 500
	MaxPosts     int // zero means no cap
}

// BackfillStats reports what a backfill pass did.
type BackfillStats struct {
	Scanned    int
	Scored     int
	Unscorable int // no text; stamped, so they leave the scan
	Skipped    int
	Failed     int
	Combined   int // of Scored, those that also gained a combined score
	Updated    int
	Pages      int
}

// Backfill scores posts that were indexed while DiD was not answering.
//
// Safe to re-run and to interrupt: it selects on the absence of
// constructive_scored_at, and writes are partial updates keyed by at_uri.
//
// A post gets a combined score only if it has none. One that is there came from
// Perspective, which takes priority. The check is made when the post is scanned,
// so do not run this at the same time as cmd/backfill_perspective.
//
// Stops with an error if DiD stops answering or keeps refusing for quota:
// carrying on would page through the window scoring nothing.
func Backfill(
	ctx context.Context,
	client *elasticsearch.Client,
	logger *common.IngestLogger,
	scorer *BatchScorer,
	cfg BackfillConfig,
	dryRun bool,
) (BackfillStats, error) {
	b := &backfill{client: client, logger: logger, scorer: scorer, dryRun: dryRun, checked: map[string]bool{}}
	scan := common.UnscoredQuery{
		Index:      cfg.SourceIndex,
		StampField: "constructive_scored_at",
		TimeField:  "indexed_at",
		Since:      cfg.Since.UTC().Format(time.RFC3339),
	}
	if !cfg.Until.IsZero() {
		scan.Until = cfg.Until.UTC().Format(time.RFC3339)
	}
	scanned, err := common.ScanUnscoredPosts(ctx, client, logger, scan, cfg.PageSize, cfg.MaxPosts,
		func(posts []common.UnscoredPost) error { return b.page(ctx, posts) })
	b.stats.Scanned, b.stats.Pages = scanned.Scanned, scanned.Pages
	return b.stats, err
}

type backfill struct {
	client  *elasticsearch.Client
	logger  *common.IngestLogger
	scorer  *BatchScorer
	dryRun  bool
	checked map[string]bool // indices known to map the fields
	stats   BackfillStats
}

// page scores one page of posts and writes the results.
func (b *backfill) page(ctx context.Context, posts []common.UnscoredPost) error {
	if err := b.checkMappings(ctx, posts); err != nil {
		return err
	}

	inputs := make([]ScoreInput, len(posts))
	for i, post := range posts {
		inputs[i] = ScoreInput{AtURI: post.AtURI, Content: post.Content}
	}
	results := b.scorer.Score(ctx, inputs)

	var stop error
	scoredAt := time.Now().UTC().Format(time.RFC3339)
	updates := make([]common.ConstructiveUpdate, 0, len(posts))
	for i, result := range results {
		post := posts[i]
		update := common.ConstructiveUpdate{
			Index: post.Index, AtURI: post.AtURI, ScoredAt: scoredAt, Language: language.Detect(post.Content),
		}
		switch result.Outcome {
		case OutcomeScored:
			update.Scores, update.ModelID = result.Scores, result.ModelID
			if !post.HasCombinedScore {
				update.Combined, update.CombinedMetadata = CombinedScore(result.Scores, result.ModelID)
				b.stats.Combined++
			}
			updates = append(updates, update)
			b.stats.Scored++
		case OutcomeNoContent:
			updates = append(updates, update)
			b.stats.Unscorable++
		case OutcomeSkipped:
			b.stats.Skipped++
		case OutcomeFailed:
			b.stats.Failed++
		}
		if errors.Is(result.Err, common.ErrCircuitOpen) || errors.Is(result.Err, ErrRateLimited) {
			stop = result.Err
		}
	}

	// Scores already paid for are written even when the run is being stopped.
	updated, err := common.BulkUpdateConstructiveScores(context.WithoutCancel(ctx), b.client, updates, b.dryRun, b.logger)
	if err != nil {
		return fmt.Errorf("write DiD scores: %w", err)
	}
	b.stats.Updated += updated
	b.logger.Info("%d scored, %d unscorable, %d skipped, %d failed, %d written",
		b.stats.Scored, b.stats.Unscorable, b.stats.Skipped, b.stats.Failed, b.stats.Updated)

	if stop != nil {
		return fmt.Errorf("DiD is not answering, stopping: %w", stop)
	}
	return nil
}

// checkMappings refuses to write to an index that does not map the fields.
// Elasticsearch would guess their types from the first post, and a wrong guess
// cannot be corrected in place. Megastream's mapping gate covers only the index
// currently being written; a backfill also reaches older ones.
func (b *backfill) checkMappings(ctx context.Context, posts []common.UnscoredPost) error {
	fields := make([]string, 0, len(RequiredIndexFields))
	for field := range RequiredIndexFields {
		fields = append(fields, field)
	}
	for _, post := range posts {
		if post.Index == "" || b.checked[post.Index] {
			continue
		}
		types, err := common.FieldMappingTypes(ctx, b.client, post.Index, fields)
		if err != nil {
			return err
		}
		if ok, reason := common.MappingSatisfies(types, RequiredIndexFields); !ok {
			return fmt.Errorf("%s does not map the score fields (%s); add them first, "+
				"as described in cmd/megastream_ingest/README.md", post.Index, reason)
		}
		b.checked[post.Index] = true
	}
	return nil
}
