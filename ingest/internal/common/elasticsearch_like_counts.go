package common

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v9"
)

// LikeIdentifier holds the at_uri and author_did pair for looking up likes
type LikeIdentifier struct {
	AtURI     string
	AuthorDID string
}

// BulkGetLikes fetches multiple like documents from Elasticsearch by at_uri with routing
func BulkGetLikes(ctx context.Context, client *elasticsearch.Client, index string, likeIDs []LikeIdentifier, logger *IngestLogger) (map[string]LikeDoc, error) {
	if len(likeIDs) == 0 {
		return make(map[string]LikeDoc), nil
	}

	// Build mget request with proper docs array structure
	docs := make([]map[string]interface{}, 0, len(likeIDs))
	for _, id := range likeIDs {
		if id.AtURI == "" {
			continue
		}

		doc := map[string]interface{}{
			"_index": index,
			"_id":    id.AtURI,
		}

		// Add routing if author_did is provided
		if id.AuthorDID != "" {
			doc["routing"] = id.AuthorDID
		}

		docs = append(docs, doc)
	}

	// Wrap docs in the required structure
	requestBody := map[string]interface{}{
		"docs": docs,
	}

	bodyJSON, err := json.Marshal(requestBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal mget request: %w", err)
	}

	// Execute mget request
	start := time.Now()
	res, err := client.Mget(
		bytes.NewReader(bodyJSON),
		client.Mget.WithContext(ctx),
	)
	logger.Metric("es.bulk_get_likes.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric("es.bulk_get_likes.error_count", 1)
		return nil, fmt.Errorf("mget request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close mget response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric("es.bulk_get_likes.error_count", 1)
		return nil, fmt.Errorf("mget request returned error: %s", res.String())
	}

	// Parse response
	var mgetResponse struct {
		Docs []struct {
			ID     string  `json:"_id"`
			Found  bool    `json:"found"`
			Source LikeDoc `json:"_source"`
		} `json:"docs"`
	}

	if err := json.NewDecoder(res.Body).Decode(&mgetResponse); err != nil {
		return nil, fmt.Errorf("failed to parse mget response: %w", err)
	}

	// Build result map
	result := make(map[string]LikeDoc)
	for _, doc := range mgetResponse.Docs {
		if doc.Found {
			result[doc.ID] = doc.Source
		} else {
			logger.Debug("Like document not found for deletion: at_uri=%s", doc.ID)
		}
	}

	return result, nil
}

// ExtractDIDFromATURI extracts the DID from an AT-URI (at://DID/collection/rkey).
// Returns empty string if the URI is malformed.
func ExtractDIDFromATURI(atURI string) string {
	if !strings.HasPrefix(atURI, "at://") {
		return ""
	}
	parts := strings.SplitN(atURI[5:], "/", 2)
	if len(parts) < 1 || parts[0] == "" {
		return ""
	}
	return parts[0]
}

// LikeCountUpdate represents a like count change for a post
type LikeCountUpdate struct {
	SubjectURI string
	Increment  int // Positive for like creation, negative for deletion
}

// aggregateLikeCountUpdates aggregates multiple updates to the same post
// Returns a map of subject_uri -> total increment
func aggregateLikeCountUpdates(updates []LikeCountUpdate) map[string]int {
	aggregated := make(map[string]int)
	for _, update := range updates {
		if update.SubjectURI != "" {
			aggregated[update.SubjectURI] += update.Increment
		}
	}
	return aggregated
}

// LikeCountResult is the post-update state of one document, parsed from the
// bulk response. Increment is the change that produced LikeCount, so callers
// can tell what the count was beforehand — which is how threshold crossings are
// detected without a second read (see PostsCrossingQualityThreshold).
type LikeCountResult struct {
	AtURI     string
	LikeCount int
	Increment int
}

// BulkUpdateLikeCounts updates like_count fields on documents using the ES update API.
// Routes each update to the correct shard by extracting the author DID from the AT-URI.
func BulkUpdateLikeCounts(ctx context.Context, client *elasticsearch.Client, index string, updates []LikeCountUpdate, dryRun bool, logger *IngestLogger) error {
	_, err := BulkUpdateLikeCountsWithResults(ctx, client, index, updates, dryRun, logger)
	return err
}

// BulkUpdateLikeCountsWithResults is BulkUpdateLikeCounts, additionally
// returning the post-update like count of every document that was updated.
// The counts come from the `get._source` the bulk request already asks for
// (filtered to like_count), so this costs no extra round trip.
func BulkUpdateLikeCountsWithResults(ctx context.Context, client *elasticsearch.Client, index string, updates []LikeCountUpdate, dryRun bool, logger *IngestLogger) ([]LikeCountResult, error) {
	if len(updates) == 0 {
		return nil, nil
	}

	if dryRun {
		logger.Debug("Dry-run: Skipping bulk update of %d post like counts", len(updates))
		return nil, nil
	}

	// Aggregate updates by subject_uri (in case same post appears multiple times)
	aggregated := aggregateLikeCountUpdates(updates)

	if len(aggregated) == 0 {
		return nil, fmt.Errorf("no valid updates in batch")
	}

	var buf bytes.Buffer
	validUpdateCount := 0
	skippedNoRouting := 0

	for subjectURI, increment := range aggregated {
		authorDID := ExtractDIDFromATURI(subjectURI)
		if authorDID == "" {
			skippedNoRouting++
			continue
		}
		validUpdateCount++

		// Elasticsearch update action metadata with shard routing
		meta := map[string]interface{}{
			"update": map[string]interface{}{
				"_index":  index,
				"_id":     subjectURI,
				"routing": authorDID,
			},
		}

		metaJSON, err := json.Marshal(meta)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal update metadata: %w", err)
		}

		buf.Write(metaJSON)
		buf.WriteByte('\n')

		// Update body with painless script
		updateBody := map[string]interface{}{
			"script": map[string]interface{}{
				"source": "if (ctx._source.like_count == null) { ctx._source.like_count = 0; } ctx._source.like_count = ctx._source.like_count + params.increment;",
				"params": map[string]interface{}{
					"increment": increment,
				},
				"lang": "painless",
			},
			// Return only the new count. "_source": true would send back the
			// whole post, embeddings included, for every update in the batch.
			"_source": []string{"like_count"},
		}

		updateJSON, err := json.Marshal(updateBody)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal update body: %w", err)
		}

		buf.Write(updateJSON)
		buf.WriteByte('\n')
	}

	if validUpdateCount == 0 {
		logger.Debug("No like-count updates to perform (no corresponding posts found)")
		return nil, nil
	}
	// Log if we skipped some updates due to missing posts
	if skippedNoRouting > 0 {
		logger.Debug("Skipped %d post like-count updates while looking for routing info due to missing posts", skippedNoRouting)
	}

	start := time.Now()
	res, err := client.Bulk(
		bytes.NewReader(buf.Bytes()),
		client.Bulk.WithContext(ctx),
	)
	logger.Metric("es.update_like_counts.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric("es.update_like_counts.error_count", 1)
		return nil, fmt.Errorf("bulk update request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric("es.update_like_counts.error_count", 1)
		return nil, fmt.Errorf("bulk update request returned error: %s", res.String())
	}

	var bulkResponse struct {
		Took   int  `json:"took"`
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			ID     string `json:"_id"`
			Status int    `json:"status"`
			Error  *struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
			Get *struct {
				Source struct {
					LikeCount *int `json:"like_count"`
				} `json:"_source"`
			} `json:"get"`
		} `json:"items"`
	}

	if err := json.NewDecoder(res.Body).Decode(&bulkResponse); err != nil {
		return nil, fmt.Errorf("failed to parse bulk update response: %w", err)
	}

	logger.Metric("es.update_like_counts.took_ms", float64(bulkResponse.Took))

	// Collect the post-update counts. Items without a `get` block are updates
	// that did not apply (most often a 404 for a post we never ingested), and
	// simply do not appear in the results.
	var results []LikeCountResult
	for _, item := range bulkResponse.Items {
		for _, details := range item {
			if details.Error != nil || details.Get == nil || details.Get.Source.LikeCount == nil {
				continue
			}
			results = append(results, LikeCountResult{
				AtURI:     details.ID,
				LikeCount: *details.Get.Source.LikeCount,
				Increment: aggregated[details.ID],
			})
		}
	}

	if bulkResponse.Errors {
		hasRealErrors := false
		notFoundCount := 0

		for _, item := range bulkResponse.Items {
			for _, details := range item {
				if details.Error != nil {
					// It's possible (though unlikely) a post is deleted
					// before we increment likes. Ignore those race situations.
					if details.Status == 404 {
						notFoundCount++
					} else {
						hasRealErrors = true
						logger.Error("Update error (status %d): %s - %s",
							details.Status, details.Error.Type, details.Error.Reason)
					}
				}
			}
		}

		if notFoundCount > 0 {
			logger.Debug("Skipped %d like-count updates due to missing posts", notFoundCount)
		}

		if hasRealErrors {
			itemsJSON, _ := json.Marshal(bulkResponse.Items)
			logger.Error("Bulk like-count update failed with errors")
			logger.Debug("Response items with errors: %s", string(itemsJSON))
			logger.Metric("es.update_like_counts.error_count", 1)
			return nil, fmt.Errorf("bulk update failed: some updates had errors")
		}
	}

	logger.Debug("Successfully updated like counts for %d posts", validUpdateCount)
	return results, nil
}
