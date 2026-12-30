package common

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/elastic/go-elasticsearch/v9"
)

// DeleteDoc represents a document to be deleted with routing information
type DeleteDoc struct {
	DocID     string
	AuthorDID string
}

// bulkResult is the response to a bulk request. T holds the per-item fields
// the caller reads, and is what gets logged when items fail.
type bulkResult[T any] struct {
	Took   int            `json:"took"`
	Errors bool           `json:"errors"`
	Items  []map[string]T `json:"items"`
}

type bulkItemError struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

// bulkIndexItem is the result of one index operation.
type bulkIndexItem struct {
	Error *bulkItemError `json:"error"`
}

// writeBulkLine appends v to a bulk request body as one line of JSON. what names
// v in the error.
func writeBulkLine(buf *bytes.Buffer, v any, what string) error {
	line, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("failed to marshal %s: %w", what, err)
	}
	buf.Write(line)
	buf.WriteByte('\n')
	return nil
}

// executeBulk sends a bulk request and decodes the response. metric prefixes the
// metric names and label names the request in errors. It returns an error only when
// the request as a whole failed: callers check Errors for items that did.
func executeBulk[T any](ctx context.Context, client *elasticsearch.Client, buf *bytes.Buffer, metric, label string, logger *IngestLogger) (*bulkResult[T], error) {
	start := time.Now()
	res, err := client.Bulk(
		bytes.NewReader(buf.Bytes()),
		client.Bulk.WithContext(ctx),
	)
	logger.Metric(metric+".duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric(metric+".error_count", 1)
		return nil, fmt.Errorf("%s request failed: %w", label, err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric(metric+".error_count", 1)
		return nil, fmt.Errorf("%s request returned error: %s", label, res.String())
	}

	var response bulkResult[T]
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return nil, fmt.Errorf("failed to parse %s response: %w", label, err)
	}

	logger.Metric(metric+".took_ms", float64(response.Took))
	return &response, nil
}

// BulkIndex indexes a batch of PostDoc or ReplyDoc documents to Elasticsearch.
func BulkIndex[T ESDoc](ctx context.Context, client *elasticsearch.Client, index string, docs []T, dryRun bool, logger *IngestLogger) error {
	if len(docs) == 0 {
		return nil
	}

	if dryRun {
		logger.Debug("Dry-run: Skipping bulk index of %d documents to index '%s'", len(docs), index)
		return nil
	}

	var buf bytes.Buffer
	validDocCount := 0

	for _, doc := range docs {
		if doc.esAtURI() == "" {
			logger.Error("Skipping document with empty at_uri (author_did: %s)", doc.esAuthorDID())
			continue
		}

		meta := map[string]interface{}{
			"index": map[string]interface{}{
				"_index":  index,
				"_id":     doc.esAtURI(),
				"routing": doc.esAuthorDID(),
			},
		}

		validDocCount++

		if err := writeBulkLine(&buf, meta, "metadata"); err != nil {
			return err
		}

		if err := writeBulkLine(&buf, doc, "document"); err != nil {
			return err
		}
	}

	if validDocCount == 0 {
		logger.Error("No valid documents to index (all had empty at_uri)")
		return fmt.Errorf("no valid documents in batch")
	}

	bulkResponse, err := executeBulk[bulkIndexItem](ctx, client, &buf, "es.bulk_index_posts", "bulk", logger)
	if err != nil {
		return err
	}

	if bulkResponse.Errors {
		itemsJSON, _ := json.Marshal(bulkResponse.Items)
		logger.Error("Bulk indexing failed with errors. Response items: %s", string(itemsJSON))
		logger.Metric("es.bulk_index_posts.error_count", 1)
		return fmt.Errorf("bulk indexing failed: some documents had errors (see logs for details)")
	}

	return nil
}

// BulkIndexPostTombstones indexes a batch of post tombstone documents to Elasticsearch
func BulkIndexPostTombstones(ctx context.Context, client *elasticsearch.Client, index string, docs []PostTombstoneDoc, dryRun bool, logger *IngestLogger) error {
	if len(docs) == 0 {
		return nil
	}

	if dryRun {
		logger.Debug("Dry-run: Skipping bulk index of %d tombstones to index '%s'", len(docs), index)
		return nil
	}

	var buf bytes.Buffer
	validDocCount := 0

	for _, doc := range docs {
		if doc.AtURI == "" {
			logger.Error("Skipping tombstone with empty at_uri (author_did: %s)", doc.AuthorDID)
			continue
		}

		meta := map[string]interface{}{
			"index": map[string]interface{}{
				"_index":  index,
				"_id":     doc.AtURI,
				"routing": doc.AuthorDID,
			},
		}

		validDocCount++

		if err := writeBulkLine(&buf, meta, "metadata"); err != nil {
			return err
		}

		if err := writeBulkLine(&buf, doc, "tombstone document"); err != nil {
			return err
		}
	}

	if validDocCount == 0 {
		logger.Error("No valid tombstones to index (all had empty at_uri)")
		return fmt.Errorf("no valid tombstones in batch")
	}

	bulkResponse, err := executeBulk[bulkIndexItem](ctx, client, &buf, "es.bulk_index_tombstones", "bulk tombstone", logger)
	if err != nil {
		return err
	}

	if bulkResponse.Errors {
		itemsJSON, _ := json.Marshal(bulkResponse.Items)
		logger.Error("Bulk tombstone indexing failed with errors. Response items: %s", string(itemsJSON))
		logger.Metric("es.bulk_index_tombstones.error_count", 1)
		return fmt.Errorf("bulk tombstone indexing failed: some documents had errors (see logs for details)")
	}

	return nil
}

// BulkDelete deletes a batch of documents from Elasticsearch by their IDs with routing
//
// Known bug, ingex#586: when index is an alias, only its current write index is
// reached. Documents in older indices return 404, which is ignored below.
func BulkDelete(ctx context.Context, client *elasticsearch.Client, index string, docs []DeleteDoc, dryRun bool, logger *IngestLogger) error {
	if len(docs) == 0 {
		return nil
	}

	if dryRun {
		logger.Debug("Dry-run: Skipping bulk delete of %d documents from index '%s'", len(docs), index)
		return nil
	}

	var buf bytes.Buffer
	validDocCount := 0

	for _, doc := range docs {
		if doc.DocID == "" {
			logger.Error("Skipping delete with empty document ID")
			continue
		}

		meta := map[string]interface{}{
			"delete": map[string]interface{}{
				"_index":  index,
				"_id":     doc.DocID,
				"routing": doc.AuthorDID,
			},
		}

		validDocCount++

		if err := writeBulkLine(&buf, meta, "delete metadata"); err != nil {
			return err
		}
	}

	if validDocCount == 0 {
		logger.Error("No valid document IDs to delete (all were empty)")
		return fmt.Errorf("no valid document IDs in batch")
	}

	type item struct {
		Error  *bulkItemError `json:"error"`
		Status int            `json:"status"`
	}
	bulkResponse, err := executeBulk[item](ctx, client, &buf, "es.bulk_delete", "bulk delete", logger)
	if err != nil {
		return err
	}

	if bulkResponse.Errors {
		hasRealErrors := false
		for _, item := range bulkResponse.Items {
			for _, details := range item {
				if details.Error != nil && details.Status != 404 {
					hasRealErrors = true
					break
				}
			}
		}

		if hasRealErrors {
			itemsJSON, _ := json.Marshal(bulkResponse.Items)
			logger.Error("Bulk delete failed with errors. Response items: %s", string(itemsJSON))
			logger.Metric("es.bulk_delete.error_count", 1)
			return fmt.Errorf("bulk delete failed: some documents had errors (see logs for details)")
		}
	}

	return nil
}

// BulkIndexLikes indexes a batch of like documents to Elasticsearch
func BulkIndexLikes(ctx context.Context, client *elasticsearch.Client, index string, docs []LikeDoc, dryRun bool, logger *IngestLogger) error {
	if len(docs) == 0 {
		return nil
	}

	if dryRun {
		logger.Debug("Dry-run: Skipping bulk index of %d likes to index '%s'", len(docs), index)
		return nil
	}

	var buf bytes.Buffer
	validDocCount := 0

	for _, doc := range docs {
		if doc.AtURI == "" {
			logger.Error("Skipping like with empty at_uri (author_did: %s)", doc.AuthorDID)
			continue
		}

		meta := map[string]interface{}{
			"index": map[string]interface{}{
				"_index":  index,
				"_id":     doc.AtURI,
				"routing": doc.AuthorDID,
			},
		}

		validDocCount++

		if err := writeBulkLine(&buf, meta, "metadata"); err != nil {
			return err
		}

		if err := writeBulkLine(&buf, doc, "like document"); err != nil {
			return err
		}
	}

	if validDocCount == 0 {
		logger.Error("No valid likes to index (all had empty at_uri)")
		return fmt.Errorf("no valid likes in batch")
	}

	bulkResponse, err := executeBulk[bulkIndexItem](ctx, client, &buf, "es.bulk_index_likes", "bulk like", logger)
	if err != nil {
		return err
	}

	if bulkResponse.Errors {
		itemsJSON, _ := json.Marshal(bulkResponse.Items)
		logger.Error("Bulk like indexing failed with errors. Response items: %s", string(itemsJSON))
		logger.Metric("es.bulk_index_likes.error_count", 1)
		return fmt.Errorf("bulk like indexing failed: some documents had errors (see logs for details)")
	}

	return nil
}

// BulkIndexLikeTombstones indexes a batch of like tombstone documents to Elasticsearch
func BulkIndexLikeTombstones(ctx context.Context, client *elasticsearch.Client, index string, docs []LikeTombstoneDoc, dryRun bool, logger *IngestLogger) error {
	if len(docs) == 0 {
		return nil
	}

	if dryRun {
		logger.Debug("Dry-run: Skipping bulk index of %d like tombstones to index '%s'", len(docs), index)
		return nil
	}

	var buf bytes.Buffer
	validDocCount := 0

	for _, doc := range docs {
		if doc.AtURI == "" {
			logger.Error("Skipping like tombstone with empty at_uri (author_did: %s)", doc.AuthorDID)
			continue
		}

		if doc.SubjectURI == "" {
			logger.Error("Skipping like tombstone with empty subject_uri (at_uri: %s)", doc.AtURI)
			continue
		}

		meta := map[string]interface{}{
			"index": map[string]interface{}{
				"_index":  index,
				"_id":     doc.AtURI,
				"routing": doc.AuthorDID,
			},
		}

		validDocCount++

		if err := writeBulkLine(&buf, meta, "metadata"); err != nil {
			return err
		}

		if err := writeBulkLine(&buf, doc, "like tombstone document"); err != nil {
			return err
		}
	}

	if validDocCount == 0 {
		logger.Error("No valid like tombstones to index (all had empty at_uri or subject_uri)")
		return fmt.Errorf("no valid like tombstones in batch")
	}

	bulkResponse, err := executeBulk[bulkIndexItem](ctx, client, &buf, "es.bulk_index_like_tombstones", "bulk like tombstone", logger)
	if err != nil {
		return err
	}

	if bulkResponse.Errors {
		itemsJSON, _ := json.Marshal(bulkResponse.Items)
		logger.Error("Bulk like tombstone indexing failed with errors. Response items: %s", string(itemsJSON))
		logger.Metric("es.bulk_index_like_tombstones.error_count", 1)
		return fmt.Errorf("bulk like tombstone indexing failed: some documents had errors (see logs for details)")
	}

	return nil
}

// BulkIndexInferences indexes a batch of inference documents to Elasticsearch (no routing)
func BulkIndexInferences(ctx context.Context, client *elasticsearch.Client, index string, docs []InferenceDoc, dryRun bool, logger *IngestLogger) error {
	if len(docs) == 0 {
		return nil
	}

	if dryRun {
		logger.Debug("Dry-run: Skipping bulk index of %d inference docs to index '%s'", len(docs), index)
		return nil
	}

	var buf bytes.Buffer
	validDocCount := 0

	for _, doc := range docs {
		if doc.AtURI == "" {
			logger.Error("Skipping inference doc with empty at_uri")
			continue
		}

		meta := map[string]interface{}{
			"index": map[string]interface{}{
				"_index": index,
				"_id":    doc.AtURI,
			},
		}

		validDocCount++

		if err := writeBulkLine(&buf, meta, "metadata"); err != nil {
			return err
		}

		if err := writeBulkLine(&buf, doc, "inference document"); err != nil {
			return err
		}
	}

	if validDocCount == 0 {
		logger.Error("No valid inference docs to index (all had empty at_uri)")
		return fmt.Errorf("no valid inference docs in batch")
	}

	bulkResponse, err := executeBulk[bulkIndexItem](ctx, client, &buf, "es.bulk_index_inferences", "bulk inference", logger)
	if err != nil {
		return err
	}

	if bulkResponse.Errors {
		itemsJSON, _ := json.Marshal(bulkResponse.Items)
		logger.Error("Bulk inference indexing failed with errors. Response items: %s", string(itemsJSON))
		logger.Metric("es.bulk_index_inferences.error_count", 1)
		return fmt.Errorf("bulk inference indexing failed: some documents had errors (see logs for details)")
	}

	return nil
}
