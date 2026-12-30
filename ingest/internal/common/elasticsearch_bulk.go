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

		metaJSON, err := json.Marshal(meta)
		if err != nil {
			return fmt.Errorf("failed to marshal metadata: %w", err)
		}

		buf.Write(metaJSON)
		buf.WriteByte('\n')

		docJSON, err := json.Marshal(doc)
		if err != nil {
			return fmt.Errorf("failed to marshal document: %w", err)
		}

		buf.Write(docJSON)
		buf.WriteByte('\n')
	}

	if validDocCount == 0 {
		logger.Error("No valid documents to index (all had empty at_uri)")
		return fmt.Errorf("no valid documents in batch")
	}

	start := time.Now()
	res, err := client.Bulk(
		bytes.NewReader(buf.Bytes()),
		client.Bulk.WithContext(ctx),
	)
	logger.Metric("es.bulk_index_posts.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric("es.bulk_index_posts.error_count", 1)
		return fmt.Errorf("bulk request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric("es.bulk_index_posts.error_count", 1)
		return fmt.Errorf("bulk request returned error: %s", res.String())
	}

	var bulkResponse struct {
		Took   int  `json:"took"`
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Error *struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
		} `json:"items"`
	}

	if err := json.NewDecoder(res.Body).Decode(&bulkResponse); err != nil {
		return fmt.Errorf("failed to parse bulk response: %w", err)
	}

	logger.Metric("es.bulk_index_posts.took_ms", float64(bulkResponse.Took))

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

		metaJSON, err := json.Marshal(meta)
		if err != nil {
			return fmt.Errorf("failed to marshal metadata: %w", err)
		}

		buf.Write(metaJSON)
		buf.WriteByte('\n')

		docJSON, err := json.Marshal(doc)
		if err != nil {
			return fmt.Errorf("failed to marshal tombstone document: %w", err)
		}

		buf.Write(docJSON)
		buf.WriteByte('\n')
	}

	if validDocCount == 0 {
		logger.Error("No valid tombstones to index (all had empty at_uri)")
		return fmt.Errorf("no valid tombstones in batch")
	}

	start := time.Now()
	res, err := client.Bulk(
		bytes.NewReader(buf.Bytes()),
		client.Bulk.WithContext(ctx),
	)
	logger.Metric("es.bulk_index_tombstones.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric("es.bulk_index_tombstones.error_count", 1)
		return fmt.Errorf("bulk tombstone request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric("es.bulk_index_tombstones.error_count", 1)
		return fmt.Errorf("bulk tombstone request returned error: %s", res.String())
	}

	var bulkResponse struct {
		Took   int  `json:"took"`
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Error *struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
		} `json:"items"`
	}

	if err := json.NewDecoder(res.Body).Decode(&bulkResponse); err != nil {
		return fmt.Errorf("failed to parse bulk tombstone response: %w", err)
	}

	logger.Metric("es.bulk_index_tombstones.took_ms", float64(bulkResponse.Took))

	if bulkResponse.Errors {
		itemsJSON, _ := json.Marshal(bulkResponse.Items)
		logger.Error("Bulk tombstone indexing failed with errors. Response items: %s", string(itemsJSON))
		logger.Metric("es.bulk_index_tombstones.error_count", 1)
		return fmt.Errorf("bulk tombstone indexing failed: some documents had errors (see logs for details)")
	}

	return nil
}

// BulkDelete deletes a batch of documents from Elasticsearch by their IDs with routing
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

		metaJSON, err := json.Marshal(meta)
		if err != nil {
			return fmt.Errorf("failed to marshal delete metadata: %w", err)
		}

		buf.Write(metaJSON)
		buf.WriteByte('\n')
	}

	if validDocCount == 0 {
		logger.Error("No valid document IDs to delete (all were empty)")
		return fmt.Errorf("no valid document IDs in batch")
	}

	start := time.Now()
	res, err := client.Bulk(
		bytes.NewReader(buf.Bytes()),
		client.Bulk.WithContext(ctx),
	)
	logger.Metric("es.bulk_delete.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric("es.bulk_delete.error_count", 1)
		return fmt.Errorf("bulk delete request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric("es.bulk_delete.error_count", 1)
		return fmt.Errorf("bulk delete request returned error: %s", res.String())
	}

	var bulkResponse struct {
		Took   int  `json:"took"`
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Error *struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
			Status int `json:"status"`
		} `json:"items"`
	}

	if err := json.NewDecoder(res.Body).Decode(&bulkResponse); err != nil {
		return fmt.Errorf("failed to parse bulk delete response: %w", err)
	}

	logger.Metric("es.bulk_delete.took_ms", float64(bulkResponse.Took))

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

		metaJSON, err := json.Marshal(meta)
		if err != nil {
			return fmt.Errorf("failed to marshal metadata: %w", err)
		}

		buf.Write(metaJSON)
		buf.WriteByte('\n')

		docJSON, err := json.Marshal(doc)
		if err != nil {
			return fmt.Errorf("failed to marshal like document: %w", err)
		}

		buf.Write(docJSON)
		buf.WriteByte('\n')
	}

	if validDocCount == 0 {
		logger.Error("No valid likes to index (all had empty at_uri)")
		return fmt.Errorf("no valid likes in batch")
	}

	start := time.Now()
	res, err := client.Bulk(
		bytes.NewReader(buf.Bytes()),
		client.Bulk.WithContext(ctx),
	)
	logger.Metric("es.bulk_index_likes.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric("es.bulk_index_likes.error_count", 1)
		return fmt.Errorf("bulk like request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric("es.bulk_index_likes.error_count", 1)
		return fmt.Errorf("bulk like request returned error: %s", res.String())
	}

	var bulkResponse struct {
		Took   int  `json:"took"`
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Error *struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
		} `json:"items"`
	}

	if err := json.NewDecoder(res.Body).Decode(&bulkResponse); err != nil {
		return fmt.Errorf("failed to parse bulk like response: %w", err)
	}

	logger.Metric("es.bulk_index_likes.took_ms", float64(bulkResponse.Took))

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

		metaJSON, err := json.Marshal(meta)
		if err != nil {
			return fmt.Errorf("failed to marshal metadata: %w", err)
		}

		buf.Write(metaJSON)
		buf.WriteByte('\n')

		docJSON, err := json.Marshal(doc)
		if err != nil {
			return fmt.Errorf("failed to marshal like tombstone document: %w", err)
		}

		buf.Write(docJSON)
		buf.WriteByte('\n')
	}

	if validDocCount == 0 {
		logger.Error("No valid like tombstones to index (all had empty at_uri or subject_uri)")
		return fmt.Errorf("no valid like tombstones in batch")
	}

	start := time.Now()
	res, err := client.Bulk(
		bytes.NewReader(buf.Bytes()),
		client.Bulk.WithContext(ctx),
	)
	logger.Metric("es.bulk_index_like_tombstones.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric("es.bulk_index_like_tombstones.error_count", 1)
		return fmt.Errorf("bulk like tombstone request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric("es.bulk_index_like_tombstones.error_count", 1)
		return fmt.Errorf("bulk like tombstone request returned error: %s", res.String())
	}

	var bulkResponse struct {
		Took   int  `json:"took"`
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Error *struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
		} `json:"items"`
	}

	if err := json.NewDecoder(res.Body).Decode(&bulkResponse); err != nil {
		return fmt.Errorf("failed to parse bulk like tombstone response: %w", err)
	}

	logger.Metric("es.bulk_index_like_tombstones.took_ms", float64(bulkResponse.Took))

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

		metaJSON, err := json.Marshal(meta)
		if err != nil {
			return fmt.Errorf("failed to marshal metadata: %w", err)
		}

		buf.Write(metaJSON)
		buf.WriteByte('\n')

		docJSON, err := json.Marshal(doc)
		if err != nil {
			return fmt.Errorf("failed to marshal inference document: %w", err)
		}

		buf.Write(docJSON)
		buf.WriteByte('\n')
	}

	if validDocCount == 0 {
		logger.Error("No valid inference docs to index (all had empty at_uri)")
		return fmt.Errorf("no valid inference docs in batch")
	}

	start := time.Now()
	res, err := client.Bulk(
		bytes.NewReader(buf.Bytes()),
		client.Bulk.WithContext(ctx),
	)
	logger.Metric("es.bulk_index_inferences.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		logger.Metric("es.bulk_index_inferences.error_count", 1)
		return fmt.Errorf("bulk inference request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close response body: %v", err)
		}
	}()

	if res.IsError() {
		logger.Metric("es.bulk_index_inferences.error_count", 1)
		return fmt.Errorf("bulk inference request returned error: %s", res.String())
	}

	var bulkResponse struct {
		Took   int  `json:"took"`
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Error *struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
		} `json:"items"`
	}

	if err := json.NewDecoder(res.Body).Decode(&bulkResponse); err != nil {
		return fmt.Errorf("failed to parse bulk inference response: %w", err)
	}

	logger.Metric("es.bulk_index_inferences.took_ms", float64(bulkResponse.Took))

	if bulkResponse.Errors {
		itemsJSON, _ := json.Marshal(bulkResponse.Items)
		logger.Error("Bulk inference indexing failed with errors. Response items: %s", string(itemsJSON))
		logger.Metric("es.bulk_index_inferences.error_count", 1)
		return fmt.Errorf("bulk inference indexing failed: some documents had errors (see logs for details)")
	}

	return nil
}
