// Command backfill_did scores posts that were indexed without scores from
// Dignity in Difference (DiD), normally because the service was down.
//
// Posts are scored as they are ingested (megastream_ingest), and one DiD does
// not answer for is indexed without its scores rather than held back. Give this
// the window of the outage:
//
//	backfill_did --since 2027-01-14T09:00:00Z --until 2027-01-14T11:30:00Z
//
// The window applies to when posts were indexed. posts.did.skipped_count and
// posts.did.failed_count show when a run is owed, and did.circuit.open_gauge
// shows the outage itself.
//
// Safe to re-run and to interrupt: scored posts drop out of the next scan. Do
// not run it at the same time as backfill_perspective.
//
// It writes to the posts indices only. The quality corpus holds its own copy of
// the combined score, made when a post is promoted, so run
// backfill_quality_index afterwards to refresh it.
//
// See greenearth-social/ingex#579.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/did"
)

func main() {
	since := flag.String("since", "", "Score posts indexed at or after this RFC 3339 time (required)")
	until := flag.String("until", "", "Score posts indexed before this RFC 3339 time (default: no upper bound)")
	tps := flag.Int("tps", 10, "Texts per second, out of the limit shared with live ingest and the api")
	maxPosts := flag.Int("max-posts", 0, "Stop after scanning this many posts (0 = no limit)")
	dryRun := flag.Bool("dry-run", false, "Scan and score without writing any documents")
	sourceIndex := flag.String("source-index", "posts_recent", "Index to scan for unscored posts")
	pageSize := flag.Int("page-size", 500, "search_after page size")
	skipTLSVerify := flag.Bool("skip-tls-verify", false, "Skip TLS certificate verification (local development only)")
	debug := flag.Bool("debug", false, "Enable debug logging")
	flag.Parse()

	config := common.LoadConfig()
	logger := common.NewLogger(config.LoggingEnabled)
	logger.SetDebugEnabled(*debug)

	from, to, err := parseWindow(*since, *until)
	if err != nil {
		logger.Error("%v", err)
		os.Exit(1)
	}
	if config.ElasticsearchURL == "" {
		logger.Error("GE_ELASTICSEARCH_URL environment variable is required")
		os.Exit(1)
	}
	if config.DiDAPIKey == "" {
		logger.Error("GE_DID_API_KEY environment variable is required")
		os.Exit(1)
	}

	esClient, err := common.NewElasticsearchClient(common.ElasticsearchConfig{
		URL:           config.ElasticsearchURL,
		APIKey:        config.ElasticsearchAPIKey,
		SkipTLSVerify: *skipTLSVerify || config.ElasticsearchTLSSkipVerify,
	}, logger)
	if err != nil {
		logger.Error("%v", err)
		os.Exit(1)
	}

	scorer := did.NewBatchScorer(
		did.NewClient(did.ClientConfig{
			Host:           config.DiDHost,
			APIKey:         config.DiDAPIKey,
			Model:          config.DiDModel,
			Timeout:        config.DiDTimeout,
			MaxRetries:     config.DiDRetryMax,
			MaxConnections: config.DiDMaxConcurrency,
		}, logger),
		did.BatchConfig{
			TextsPerSecond: *tps,
			// No burst beyond a single request: live ingest needs that room.
			Burst:          config.DiDChunkSize,
			ChunkSize:      config.DiDChunkSize,
			MaxConcurrency: config.DiDMaxConcurrency,
		}, logger)

	logger.Info("Green Earth Ingex - DiD Backfill")
	logger.Info("Source: %s | indexed from %s until %s | %d texts/s | max posts: %d",
		*sourceIndex, from.Format(time.RFC3339), untilDescription(to), *tps, *maxPosts)
	if *dryRun {
		logger.Info("Running in DRY-RUN mode - posts will be scored but nothing written")
	}

	// Ctrl-C stops after writing what has already been scored.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	start := time.Now()
	stats, err := did.Backfill(ctx, esClient, logger, scorer, did.BackfillConfig{
		SourceIndex: *sourceIndex,
		Since:       from,
		Until:       to,
		PageSize:    *pageSize,
		MaxPosts:    *maxPosts,
	}, *dryRun)

	logger.Info("Backfill finished in %s: %d scanned, %d scored (%d gained a combined score), %d unscorable, %d skipped, %d failed, %d written",
		time.Since(start).Round(time.Second),
		stats.Scanned, stats.Scored, stats.Combined, stats.Unscorable, stats.Skipped, stats.Failed, stats.Updated)
	if left := stats.Skipped + stats.Failed; left > 0 {
		logger.Info("%d posts remain unscored; run this again to retry them", left)
	}
	if stats.Updated > 0 {
		logger.Info("Now run backfill_quality_index: posts already in the quality corpus keep their old scores until it does")
	}
	if err != nil {
		logger.Error("%v", err)
		os.Exit(1) //nolint:gocritic // exitAfterDefer: stop only restores signal handling
	}
}

// parseWindow reads the --since and --until flags. --since has no default: the
// posts in the index from before DiD was added are all unscored, and scoring
// them by accident would take days of shared quota.
func parseWindow(since, until string) (from, to time.Time, err error) {
	if since == "" {
		return from, to, fmt.Errorf("--since is required, e.g. --since 2027-01-14T09:00:00Z")
	}
	if from, err = time.Parse(time.RFC3339, since); err != nil {
		return from, to, fmt.Errorf("--since: %w", err)
	}
	if until == "" {
		return from, to, nil
	}
	if to, err = time.Parse(time.RFC3339, until); err != nil {
		return from, to, fmt.Errorf("--until: %w", err)
	}
	if !to.After(from) {
		return from, to, fmt.Errorf("--until (%s) must be after --since (%s)", until, since)
	}
	return from, to, nil
}

func untilDescription(until time.Time) string {
	if until.IsZero() {
		return "now"
	}
	return until.Format(time.RFC3339)
}
