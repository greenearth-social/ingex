package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/jetstream_ingest"
)

// startBlocklistExport writes the accounts the rate limiter has blocked to
// config.BlocklistDestination in GCS every blockDur/2, in a goroutine tracked by
// background, until ctx is done. If the GCS client cannot be created, it logs the
// error and ingestion goes on without the export.
func startBlocklistExport(ctx context.Context, background *sync.WaitGroup, config *common.Config, rateLimiter *jetstream_ingest.RateLimiter, blockDur time.Duration, logger *common.IngestLogger) {
	gcsClient, err := storage.NewClient(ctx)
	if err != nil {
		logger.Error("Failed to create GCS client for blocklist export: %v (continuing without blocklist export)", err)
	} else {
		// Parse gs://bucket/prefix from BlocklistDestination
		dest := strings.TrimPrefix(config.BlocklistDestination, "gs://")
		parts := strings.SplitN(dest, "/", 2)
		blocklistBucket := parts[0]
		blocklistPrefix := ""
		if len(parts) == 2 {
			blocklistPrefix = parts[1]
		}

		type BlockWindow struct {
			Start time.Time `json:"start"`
			End   time.Time `json:"end"`
		}
		var historyMu sync.Mutex
		blocklistHistory := make(map[string][]BlockWindow)

		background.Add(1)
		go func() {
			defer background.Done()
			defer func() {
				if cerr := gcsClient.Close(); cerr != nil {
					logger.Error("Failed to close GCS client: %v", cerr)
				}
			}()
			ticker := time.NewTicker(blockDur / 2)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					snapshot := rateLimiter.GetBlockedAccounts()
					historyMu.Lock()
					for did, entry := range snapshot {
						blocklistHistory[did] = append(blocklistHistory[did], BlockWindow{
							Start: entry.BlockedAt,
							End:   entry.BlockedAt.Add(entry.Duration),
						})
					}
					data, err := json.Marshal(blocklistHistory)
					if err != nil {
						logger.Error("Failed to marshal blocklist: %v", err)
						historyMu.Unlock()
						continue
					}
					ts := time.Now().UTC().Format("20060102_150405")
					objectName := fmt.Sprintf("blocked_accts_%s.json", ts)
					objectPath := fmt.Sprintf("%s/%s", blocklistPrefix, objectName)
					if blocklistPrefix == "" {
						objectPath = objectName
					}
					wc := gcsClient.Bucket(blocklistBucket).Object(objectPath).NewWriter(ctx)
					if _, werr := wc.Write(data); werr != nil {
						logger.Error("Failed to write blocklist to GCS: %v", werr)
						logger.Metric("jetstream.blocklist_export_error_count", 1)
						if cerr := wc.Close(); cerr != nil {
							logger.Error("Failed to close GCS writer after write error: %v", cerr)
						}
						historyMu.Unlock()
						continue
					}
					if werr := wc.Close(); werr != nil {
						logger.Error("Failed to close GCS writer for blocklist: %v", werr)
						logger.Metric("jetstream.blocklist_export_error_count", 1)
						historyMu.Unlock()
						continue
					}
					blocklistHistory = make(map[string][]BlockWindow)
					historyMu.Unlock()
					logger.Debug("Exported blocklist snapshot to gs://%s/%s", blocklistBucket, objectPath)
				}
			}
		}()
	}
}
