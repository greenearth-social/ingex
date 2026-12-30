package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/did"
	"github.com/greenearth/ingest/internal/inference"
	"github.com/greenearth/ingest/internal/language"
	"github.com/greenearth/ingest/internal/megastream_ingest"
	"github.com/greenearth/ingest/internal/perspective"
)

func main() {
	// Parse command line flags
	dryRun := flag.Bool("dry-run", false, "Run in dry-run mode (no writes to Elasticsearch)")
	skipTLSVerify := flag.Bool("skip-tls-verify", false, "Skip TLS certificate verification (use for local development only)")
	source := flag.String("source", "local", "Source of SQLite files: 'local' or 's3'")
	mode := flag.String("mode", "once", "Ingestion mode: 'once' or 'spool'")
	noRewind := flag.Bool("no-rewind", false, "Do not rewind to last processed timestamp on startup (drops intervening data)")
	startupWithLastFile := flag.Bool("startup-with-last-file", false, "Process the most recent file on startup, even if before the default cursor")
	maxRewindMinutes := flag.Int("max-rewind", 0, "Maximum number of minutes to rewind cursor on startup (0 = unlimited)")
	debug := flag.Bool("debug", false, "Enable debug logging")
	noPerspective := flag.Bool("no-perspective", false, "Skip Perspective API scoring of posts")
	noDiD := flag.Bool("no-did", false, "Skip Dignity in Difference (DiD) scoring of posts")
	flag.Parse()

	// Load configuration
	config := common.LoadConfig()
	if *noPerspective {
		// The kill switch is an absent key, so the flag just clears it rather
		// than threading a second disable signal through to indexDocuments.
		config.PerspectiveAPIKey = ""
	}
	logger := common.NewLogger(config.LoggingEnabled)
	logger.SetDebugEnabled(*debug)
	otelCollector, otelErr := common.NewOTelMetricCollector("megastream-ingest", config.Environment, config.GCPProjectID, config.GCPRegion, config.MetricExportIntervalSec)
	if otelErr != nil {
		logger.Error("Failed to create OTel metric collector: %v (continuing without metrics)", otelErr)
	} else {
		logger.SetMetricCollector(otelCollector)
		defer func() {
			if err := otelCollector.Shutdown(context.Background()); err != nil {
				logger.Error("Failed to shutdown OTel metric collector: %v", err)
			}
		}()
	}

	logger.Info("Green Earth Ingex - BlueSky Ingest Service")
	if *dryRun {
		logger.Info("Running in DRY-RUN mode - no writes to Elasticsearch")
	}
	if *noRewind {
		logger.Info("Rewind disabled - starting from current time")
	}
	if *startupWithLastFile {
		logger.Info("Startup-with-last-file enabled - will process most recent file on startup")
	}

	// Create context with cancellation for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start health check server
	healthServer, err := common.NewHealthServer(8080, 8089, logger)
	if err != nil {
		logger.Error("Failed to create health check server: %v", err)
		os.Exit(1)
	}
	go func() {
		if err := healthServer.Start(ctx); err != nil {
			logger.Error("Health server failed: %v", err)
			cancel()
		}
	}()

	// Handle signals for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		logger.Info("Received shutdown signal, finishing current batch...")
		cancel()
	}()

	logger.Info("Starting SQLite ingestion (source: %s, mode: %s)", *source, *mode)
	if err := runIngestion(ctx, config, logger, healthServer, *source, *mode, *dryRun, *skipTLSVerify, *noRewind, *startupWithLastFile, *noDiD, *maxRewindMinutes); err != nil {
		logger.Error("%v", err)
		os.Exit(1)
	}
}

func runIngestion(ctx context.Context, config *common.Config, logger *common.IngestLogger, healthServer *common.HealthServer, source, mode string, dryRun, skipTLSVerify, noRewind, startupWithLastFile, noDiD bool, maxRewindMinutes int) error {
	// Validate source parameter
	if source != "local" && source != "s3" {
		return fmt.Errorf("invalid source: %s (must be 'local' or 's3')", source)
	}

	// Validate mode parameter
	if mode != "once" && mode != "spool" {
		return fmt.Errorf("invalid mode: %s (must be 'once' or 'spool')", mode)
	}

	// Validate Elasticsearch configuration
	if config.ElasticsearchURL == "" {
		return fmt.Errorf("GE_ELASTICSEARCH_URL environment variable is required")
	}

	if !dryRun && config.ElasticsearchAPIKey == "" {
		return fmt.Errorf("GE_ELASTICSEARCH_API_KEY environment variable is required")
	}

	// Validate source-specific configuration
	switch source {
	case "local":
		if config.LocalSQLiteDBPath == "" {
			return fmt.Errorf("GE_LOCAL_SQLITE_DB_PATH environment variable is required for local source")
		}
	case "s3":
		if config.S3SQLiteDBBucket == "" {
			return fmt.Errorf("GE_AWS_S3_BUCKET environment variable is required for s3 source")
		}
		if config.S3SQLiteDBPrefix == "" {
			return fmt.Errorf("GE_AWS_S3_PREFIX environment variable is required for s3 source")
		}
	}

	// Initialize state manager
	stateManager, err := common.NewStateManager(config.MegastreamStateFile, logger)
	if err != nil {
		return fmt.Errorf("failed to initialize state manager: %w", err)
	}

	// Write instance coordination file with current timestamp
	// This allows other instances to detect when a new instance has started
	myStartTime := time.Now().UnixMicro()
	if err := stateManager.WriteInstanceInfo(myStartTime); err != nil {
		return fmt.Errorf("failed to write instance info: %w", err)
	}
	logger.Info("Wrote instance coordination file with start time: %d", myStartTime)

	// Handle cursor initialization based on flags
	if noRewind {
		// If no-rewind is enabled, update cursor to current time (service start time)
		currentTime := time.Now().UnixMicro()
		if err := stateManager.UpdateCursor(currentTime); err != nil {
			return fmt.Errorf("failed to update cursor for no-rewind mode: %w", err)
		}
		logger.Info("No-rewind mode: set cursor to service start time: %d", currentTime)
	} else if maxRewindMinutes > 0 {
		// Apply max-rewind limit if specified
		if cursor := stateManager.GetCursor(); cursor != nil {
			currentTime := time.Now().UnixMicro()
			maxRewindUs := int64(maxRewindMinutes) * 60 * 1000000 // Convert minutes to microseconds
			minAllowedTime := currentTime - maxRewindUs

			if cursor.LastTimeUs < minAllowedTime {
				logger.Info("Cursor %d is older than max-rewind limit (%d minutes), clamping to %d", cursor.LastTimeUs, maxRewindMinutes, minAllowedTime)
				if err := stateManager.UpdateCursor(minAllowedTime); err != nil {
					return fmt.Errorf("failed to update cursor for max-rewind limit: %w", err)
				}
			}
		}
	} else if startupWithLastFile {
		// If startup-with-last-file is enabled, find and set cursor to process the most recent file
		var mostRecentFileTime int64
		var err error

		switch source {
		case "local":
			mostRecentFileTime, err = findMostRecentLocalFile(config.LocalSQLiteDBPath, logger)
		case "s3":
			mostRecentFileTime, err = findMostRecentS3File(ctx, config.S3SQLiteDBBucket, config.S3SQLiteDBPrefix, config.AWSRegion, config.AWSS3AccessKey, config.AWSS3SecretKey, logger)
		}

		if err != nil {
			return fmt.Errorf("failed to find most recent file for startup-with-last-file mode: %w", err)
		}

		if mostRecentFileTime > 0 {
			// Set cursor to just before the most recent file so it gets processed
			cursorTime := mostRecentFileTime - 1
			if err := stateManager.UpdateCursor(cursorTime); err != nil {
				return fmt.Errorf("failed to update cursor for startup-with-last-file mode: %w", err)
			}
			logger.Info("Startup-with-last-file mode: set cursor to %d to process most recent file", cursorTime)
		} else {
			logger.Info("Startup-with-last-file mode: no files found, using default cursor")
		}
	} else {
		cursor := stateManager.GetCursor()
		if cursor != nil {
			logger.Info("Rewinding to last processed timestamp: %d", cursor.LastTimeUs)
		}
	}

	// Initialize Elasticsearch client
	esConfig := common.ElasticsearchConfig{
		URL:           config.ElasticsearchURL,
		APIKey:        config.ElasticsearchAPIKey,
		SkipTLSVerify: skipTLSVerify || config.ElasticsearchTLSSkipVerify,
	}

	esClient, err := common.NewElasticsearchClient(esConfig, logger)
	if err != nil {
		return err
	}

	if config.InferenceBaseURL == "" && !dryRun {
		return fmt.Errorf("GE_INFERENCE_BASE_URL is required (use --dry-run to skip inference)")
	}
	if config.InferenceAPIKey == "" && !dryRun {
		return fmt.Errorf("GE_INFERENCE_API_KEY is required (use --dry-run to skip inference)")
	}
	var embedder *inference.BatchEmbedder
	if !dryRun {
		inferenceClient := inference.NewClient(inference.ClientConfig{
			BaseURL:        config.InferenceBaseURL,
			APIKey:         config.InferenceAPIKey,
			Timeout:        config.InferenceTimeout,
			MaxRetries:     config.InferenceRetryMax,
			MaxConnections: config.InferenceMaxConcurrency,
		}, logger)
		embedder = inference.NewBatchEmbedder(inferenceClient, config.InferenceChunkSize, config.InferenceMaxConcurrency, logger)
		logger.Info("Post-tower embeddings enabled (inference service: %s)", config.InferenceBaseURL)
	} else {
		logger.Info("Post-tower embeddings disabled (dry-run)")
	}

	// Perspective scoring (api#368). Unlike inference this is optional in
	// every environment: an unset GE_PERSPECTIVE_API_KEY (or --no-perspective)
	// leaves posts unscored and ingestion otherwise unchanged, which is the
	// kill switch if scoring turns out to be a problem in production.
	var scorer *perspective.BatchScorer
	if config.PerspectiveEnabled() && !dryRun {
		policy, err := perspective.ParseQuotaPolicy(config.PerspectiveOnQuota)
		if err != nil {
			return fmt.Errorf("GE_PERSPECTIVE_ON_QUOTA: %w", err)
		}
		perspectiveClient := perspective.NewClient(perspective.ClientConfig{
			Host:           config.PerspectiveHost,
			APIKey:         config.PerspectiveAPIKey,
			Timeout:        config.PerspectiveTimeout,
			MaxRetries:     config.PerspectiveRetryMax,
			MaxConnections: config.PerspectiveMaxConcurrency,
		}, logger)
		scorer = perspective.NewBatchScorer(perspectiveClient, config.PerspectiveQPS, config.PerspectiveMaxConcurrency, policy, logger)
		logger.Info("Perspective scoring enabled (%d qps of the shared quota, on-quota policy: %s)", config.PerspectiveQPS, policy)
	} else if dryRun {
		logger.Info("Perspective scoring disabled (dry-run)")
	} else {
		logger.Info("Perspective scoring disabled (GE_PERSPECTIVE_API_KEY is not set)")
	}

	// DiD scoring (ingex#579). A missing key is an error, not a switch: DiD is
	// the only scorer left once Perspective shuts down, and running without it
	// by accident would show up only as posts quietly losing their scores.
	var didScorer *did.BatchScorer
	switch {
	case dryRun:
		logger.Info("DiD scoring disabled (dry-run)")
	case noDiD:
		logger.Info("DiD scoring disabled (--no-did)")
	case config.DiDAPIKey == "":
		return fmt.Errorf("GE_DID_API_KEY is required (use --no-did to run without DiD scoring)")
	default:
		didScorer = did.NewBatchScorer(
			did.NewClient(did.ClientConfig{
				Host:           config.DiDHost,
				APIKey:         config.DiDAPIKey,
				Model:          config.DiDModel,
				Timeout:        config.DiDTimeout,
				MaxRetries:     config.DiDRetryMax,
				MaxConnections: config.DiDMaxConcurrency,
			}, logger),
			did.BatchConfig{
				TextsPerSecond: config.DiDTPS,
				Burst:          config.DiDBurst,
				ChunkSize:      config.DiDChunkSize,
				MaxConcurrency: config.DiDMaxConcurrency,
			}, logger)
		logger.Info("DiD scoring enabled (%d texts/s of the account's limit)", config.DiDTPS)

		// Now rather than during the first batch, whose deadline is running.
		language.Preload()
	}

	// Ensure period-based indices exist and are the write target for posts and
	// post_tombstones. Runs at startup and every minute so that period rollovers
	// are detected promptly without waiting for the next batch flush.
	if !dryRun {
		ensureIndices := func() error {
			indexCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for _, alias := range []string{"posts", "post_tombstones", "replies", "reply_tombstones"} {
				name := common.CurrentIndexName(alias, config.IndexPeriod)
				if err := common.EnsureIndex(indexCtx, esClient, name, alias, logger); err != nil {
					return fmt.Errorf("failed to ensure index for %s: %w", alias, err)
				}
			}
			// Re-checked on every tick, after EnsureIndex has created the
			// current period index, so the gate opens on its own at the
			// boundary when a fresh index picks up the template.
			postsIndex := common.CurrentIndexName("posts", config.IndexPeriod)
			if scorer != nil {
				refreshScoringGate(indexCtx, esClient, scorer, perspectiveGate, postsIndex, logger)
			}
			if didScorer != nil {
				refreshScoringGate(indexCtx, esClient, didScorer, didGate, postsIndex, logger)
			}
			return nil
		}

		if err := ensureIndices(); err != nil {
			return err
		}

		go func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := ensureIndices(); err != nil {
						logger.Error("%v", err)
					}
				}
			}
		}()
	}

	// Initialize spooler
	var spooler megastream_ingest.Spooler
	interval := time.Duration(config.SpoolIntervalSec) * time.Second

	if source == "local" {
		spooler = megastream_ingest.NewLocalSpooler(config.LocalSQLiteDBPath, mode, interval, stateManager, logger)
	} else {
		spooler, err = megastream_ingest.NewS3Spooler(config.S3SQLiteDBBucket, config.S3SQLiteDBPrefix, config.AWSRegion, config.AWSS3AccessKey, config.AWSS3SecretKey, mode, interval, stateManager, logger)
		if err != nil {
			return fmt.Errorf("failed to create S3 spooler: %w", err)
		}
	}

	// Start spooler
	if err := spooler.Start(ctx); err != nil {
		return fmt.Errorf("failed to start spooler: %w", err)
	}

	// Mark service as healthy once we've successfully started the spooler
	healthServer.SetHealthy(true, fmt.Sprintf("Processing %s data in %s mode", source, mode))

	// Process rows from spooler
	rowChan := spooler.GetRowChannel()

	// Sample memory often enough to catch the climb before an OOM kill: on
	// Cloud Run a large spool file can take the instance from idle to its
	// limit in about a minute.
	common.StartMemorySampler(ctx, logger, 15*time.Second, func() string {
		return fmt.Sprintf("row_queue=%d", len(rowChan))
	})

	var msgs []common.MegaStreamMessage
	var inferencesBatch []common.InferenceDoc
	var tombstoneBatch []common.PostTombstoneDoc
	var deleteBatch []common.DeleteDoc
	var hashtagUpdates []common.HashtagUpdate
	const batchSize = 512
	var pendingFlush *pendingPostFlush
	processedCount := 0
	deletedCount := 0
	skippedCount := 0
	hashtagCount := 0

	for {
		select {
		case <-ctx.Done():
			logger.Info("Shutdown signal received, stopping ingestion")
			goto cleanup
		case row, ok := <-rowChan:
			if !ok {
				logger.Info("Spooler channel closed, finishing remaining batch")
				goto cleanup
			}

			logger.Metric("megastream.inbound_count", 1)
			msg := common.NewMegaStreamMessage(row.AtURI, row.DID, row.RawPost, row.Inferences, logger)

			// Skip rows with empty at_uri unless it's an account deletion event
			if row.AtURI == "" && !msg.IsAccountDeletion() {
				logger.Debug("Skipping row with empty at_uri from file %s (did: %s)", row.SourceFilename, row.DID)
				logger.Metric("megastream.validation_skip_count", 1)
				skippedCount++
				continue
			}

			if !common.ShouldSampleDID(row.DID, config.Environment) {
				logger.Metric("megastream.sample_dropped_count", 1)
				skippedCount++
				continue
			}

			// Handle different event types with if-else chain
			if msg.IsAccountDeletion() {
				// Flush all pending batches before account deletion
				// This prevents post creation/deletion events from being processed
				// after the account deletion (which would be out of order)

				// Drain any in-flight async post flush before proceeding
				if pendingFlush != nil {
					flushCount, _ := drainPendingFlush(pendingFlush)
					pendingFlush = nil
					processedCount += flushCount
				}

				// Flush post creation batch
				if len(msgs) > 0 {
					batchCtx, cancelBatchCtx := context.WithTimeout(context.Background(), 30*time.Second)
					count := indexDocuments(batchCtx, msgs, esClient, embedder, scorer, didScorer, dryRun, logger, "account deletion flush")
					processedCount += count
					// Check if a newer instance has started (every 1000 docs to avoid excessive GCS reads)
					if processedCount%1000 == 0 {
						if stateManager.CheckForNewerInstance(myStartTime) {
							logger.Info("Newer instance detected, exiting")
							cancelBatchCtx()
							goto cleanup
						}
					}
					if dryRun {
						logger.Info("Dry-run: Would index batch before account deletion: %d documents", count)
					} else {
						logger.Info("Indexed batch before account deletion: %d documents", count)
					}
					msgs = msgs[:0]

					if len(inferencesBatch) > 0 {
						if err := common.BulkIndexInferences(batchCtx, esClient, "inferences", inferencesBatch, dryRun, logger); err != nil {
							logger.Error("Failed to bulk index inferences before account deletion: %v", err)
						} else if dryRun {
							logger.Debug("Dry-run: Would index inferences before account deletion: %d", len(inferencesBatch))
						} else {
							logger.Debug("Indexed inferences before account deletion: %d", len(inferencesBatch))
						}
						inferencesBatch = inferencesBatch[:0]
					}

					cancelBatchCtx()
				}

				// Flush post deletion batch (tombstones + deletes)
				if len(tombstoneBatch) > 0 {
					batchCtx, cancelBatchCtx := context.WithTimeout(context.Background(), 30*time.Second)
					var wg sync.WaitGroup
					wg.Add(2)
					go common.BulkIndexWorker(&wg, batchCtx, esClient, "post_tombstones", tombstoneBatch, dryRun, logger, common.BulkIndexPostTombstones, "index tombstones to")
					go common.BulkIndexWorker(&wg, batchCtx, esClient, "reply_tombstones", tombstoneBatch, dryRun, logger, common.BulkIndexPostTombstones, "index tombstones to")
					wg.Wait()
					wg.Add(2)
					go common.BulkIndexWorker(&wg, batchCtx, esClient, "posts", deleteBatch, dryRun, logger, common.BulkDelete, "delete from")
					go common.BulkIndexWorker(&wg, batchCtx, esClient, "replies", deleteBatch, dryRun, logger, common.BulkDelete, "delete from")
					wg.Wait()
					deletedCount += len(deleteBatch)
					tombstoneBatch = tombstoneBatch[:0]
					deleteBatch = deleteBatch[:0]
					cancelBatchCtx()
				}

				// Now process account deletion
				if err := handleAccountDeletion(ctx, msg, esClient, dryRun, logger, &deletedCount); err != nil {
					logger.Error("Failed to handle account deletion for DID %s: %v", msg.GetAuthorDID(), err)
					logger.Metric("megastream.account_deletion_error_count", 1)
				}
			} else if msg.IsDelete() {
				// Post deletion - add to batch
				tombstone := common.CreatePostTombstoneDoc(msg)
				tombstoneBatch = append(tombstoneBatch, tombstone)
				deleteBatch = append(deleteBatch, common.DeleteDoc{
					DocID:     msg.GetAtURI(),
					AuthorDID: msg.GetAuthorDID(),
				})

				if len(tombstoneBatch) >= batchSize {
					batchCtx, cancelBatchCtx := context.WithTimeout(context.Background(), 30*time.Second)
					var wg sync.WaitGroup
					wg.Add(2)
					go common.BulkIndexWorker(&wg, batchCtx, esClient, "post_tombstones", tombstoneBatch, dryRun, logger, common.BulkIndexPostTombstones, "index tombstones to")
					go common.BulkIndexWorker(&wg, batchCtx, esClient, "reply_tombstones", tombstoneBatch, dryRun, logger, common.BulkIndexPostTombstones, "index tombstones to")
					wg.Wait()
					wg.Add(2)
					go common.BulkIndexWorker(&wg, batchCtx, esClient, "posts", deleteBatch, dryRun, logger, common.BulkDelete, "delete from")
					go common.BulkIndexWorker(&wg, batchCtx, esClient, "replies", deleteBatch, dryRun, logger, common.BulkDelete, "delete from")
					wg.Wait()
					deletedCount += len(deleteBatch)

					tombstoneBatch = tombstoneBatch[:0]
					deleteBatch = deleteBatch[:0]
					cancelBatchCtx()
				}
			} else {
				// Post creation - accumulate messages first
				msgs = append(msgs, msg)

				// Accumulate inference doc if inferences data is present
				if row.Inferences != "" && row.Inferences != "{}" {
					inferencesBatch = append(inferencesBatch, common.InferenceDoc{
						AtURI:      row.AtURI,
						Inferences: json.RawMessage(row.Inferences),
						IndexedAt:  time.Now().UTC().Format(time.RFC3339),
					})
				}

				// Extract hashtags from the post content
				hashtags := common.ExtractHashtags(msg.GetContent(), msg.GetCreatedAt())
				hashtagUpdates = append(hashtagUpdates, hashtags...)

				if len(msgs) >= batchSize {
					// Drain the previous async post flush and process its result before
					// dispatching the next batch. By the time a new batch has filled
					// (batchSize rows), the previous inference + ES write has had the
					// entire fill window to complete concurrently.
					if pendingFlush != nil {
						flushCount, flushLastMsg := drainPendingFlush(pendingFlush)
						pendingFlush = nil
						processedCount += flushCount
						if flushLastMsg != nil && flushLastMsg.GetTimeUs() > 0 {
							freshness := float64(common.CalculateFreshness(flushLastMsg.GetTimeUs()))
							logger.Metric("freshness_sec", freshness)
							logger.Metric("freshness_sec_gauge", freshness)
						}
						if processedCount%1000 == 0 {
							if stateManager.CheckForNewerInstance(myStartTime) {
								logger.Info("Newer instance detected, exiting")
								goto cleanup
							}
						}
						if dryRun {
							logger.Debug("Dry-run: Would index batch: %d documents (total: %d, deleted: %d, skipped: %d)", flushCount, processedCount, deletedCount, skippedCount)
						} else {
							logger.Debug("Indexed batch: %d documents (total: %d, deleted: %d, skipped: %d)", flushCount, processedCount, deletedCount, skippedCount)
						}
						if flushCount > 0 && (processedCount/flushCount%100) == 0 {
							logger.Info("Progress: %d documents processed (deleted: %d, skipped: %d)", processedCount, deletedCount, skippedCount)
						}
					}

					// Transfer slice ownership to the goroutine; give the main loop a
					// fresh backing array so appends don't race with the goroutine.
					batchMsgs := msgs
					msgs = make([]common.MegaStreamMessage, 0, batchSize)
					pendingFlush = dispatchIndexPosts(batchMsgs, esClient, embedder, scorer, didScorer, dryRun, logger)

					// Flush inferences and hashtags synchronously — they are fast
					// (no inference service call) and should stay ordered with posts.
					batchCtx, cancelBatchCtx := context.WithTimeout(context.Background(), 30*time.Second)

					if len(inferencesBatch) > 0 {
						if err := common.BulkIndexInferences(batchCtx, esClient, "inferences", inferencesBatch, dryRun, logger); err != nil {
							logger.Error("Failed to bulk index inferences: %v", err)
						} else if dryRun {
							logger.Debug("Dry-run: Would index %d inference docs", len(inferencesBatch))
						} else {
							logger.Debug("Indexed %d inference docs", len(inferencesBatch))
						}
						inferencesBatch = inferencesBatch[:0]
					}

					if len(hashtagUpdates) > 0 {
						if err := common.BulkUpdateHashtagCounts(batchCtx, esClient, "hashtags", hashtagUpdates, dryRun, logger); err != nil {
							logger.Error("Failed to bulk update hashtag counts: %v", err)
						} else {
							hashtagCount += len(hashtagUpdates)
							if dryRun {
								logger.Debug("Dry-run: Would update %d hashtag counts (total: %d)", len(hashtagUpdates), hashtagCount)
							} else {
								logger.Debug("Updated %d hashtag counts (total: %d)", len(hashtagUpdates), hashtagCount)
							}
						}
						hashtagUpdates = hashtagUpdates[:0]
					}

					cancelBatchCtx()
				}
			}
		}
	}

cleanup:
	// Create a separate context for cleanup operations with a 30-second timeout
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cleanupCancel()

	// Drain any in-flight async post flush before writing the final batch
	if pendingFlush != nil {
		flushCount, _ := drainPendingFlush(pendingFlush)
		processedCount += flushCount
	}

	// Index remaining documents in batch
	if len(msgs) > 0 {
		count := indexDocuments(cleanupCtx, msgs, esClient, embedder, scorer, didScorer, dryRun, logger, "cleanup")
		processedCount += count
		if dryRun {
			logger.Debug("Dry-run: Would index final batch: %d documents", count)
		} else {
			logger.Debug("Indexed final batch: %d documents", count)
		}
	}

	// Index remaining inference docs
	if len(inferencesBatch) > 0 {
		if err := common.BulkIndexInferences(cleanupCtx, esClient, "inferences", inferencesBatch, dryRun, logger); err != nil {
			logger.Error("Failed to bulk index final inference batch: %v", err)
		} else if dryRun {
			logger.Debug("Dry-run: Would index final batch: %d inference docs", len(inferencesBatch))
		} else {
			logger.Debug("Indexed final batch: %d inference docs", len(inferencesBatch))
		}
	}

	// Update remaining hashtag counts
	if len(hashtagUpdates) > 0 {
		if err := common.BulkUpdateHashtagCounts(cleanupCtx, esClient, "hashtags", hashtagUpdates, dryRun, logger); err != nil {
			logger.Error("Failed to bulk update final hashtag counts: %v", err)
		} else {
			hashtagCount += len(hashtagUpdates)
			if dryRun {
				logger.Debug("Dry-run: Would update final %d hashtag counts", len(hashtagUpdates))
			} else {
				logger.Debug("Updated final %d hashtag counts", len(hashtagUpdates))
			}
		}
	}

	// Index remaining tombstones and delete posts
	if len(tombstoneBatch) > 0 {
		var wg sync.WaitGroup
		wg.Add(2)
		go common.BulkIndexWorker(&wg, cleanupCtx, esClient, "post_tombstones", tombstoneBatch, dryRun, logger, common.BulkIndexPostTombstones, "index tombstones to")
		go common.BulkIndexWorker(&wg, cleanupCtx, esClient, "reply_tombstones", tombstoneBatch, dryRun, logger, common.BulkIndexPostTombstones, "index tombstones to")
		wg.Wait()
		wg.Add(2)
		go common.BulkIndexWorker(&wg, cleanupCtx, esClient, "posts", deleteBatch, dryRun, logger, common.BulkDelete, "delete from")
		go common.BulkIndexWorker(&wg, cleanupCtx, esClient, "replies", deleteBatch, dryRun, logger, common.BulkDelete, "delete from")
		wg.Wait()
		deletedCount += len(deleteBatch)
	}

	logger.Info("Spooler ingestion complete. Processed: %d, Deleted: %d, Skipped: %d, Hashtag updates: %d", processedCount, deletedCount, skippedCount, hashtagCount)
	return nil
}
