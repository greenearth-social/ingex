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

// SearchResponse represents the response from an Elasticsearch search query
type SearchResponse struct {
	Took     int        `json:"took"`
	TimedOut bool       `json:"timed_out"`
	Shards   ShardsInfo `json:"_shards"`
	Hits     Hits       `json:"hits"`
}

// ShardsInfo contains information about the shards that were queried
type ShardsInfo struct {
	Total      int `json:"total"`
	Successful int `json:"successful"`
	Skipped    int `json:"skipped"`
	Failed     int `json:"failed"`
}

// Hits contains the search results
type Hits struct {
	Total    TotalHits `json:"total"`
	MaxScore float64   `json:"max_score"`
	Hits     []Hit     `json:"hits"`
}

// TotalHits contains the total number of hits and their relation
type TotalHits struct {
	Value    int    `json:"value"`
	Relation string `json:"relation"`
}

// Hit represents a single search hit
type Hit struct {
	Index  string                     `json:"_index"`
	ID     string                     `json:"_id"`
	Score  float64                    `json:"_score"`
	Sort   []interface{}              `json:"sort,omitempty"`
	Source PostData                   `json:"_source"`
	Fields map[string]json.RawMessage `json:"fields,omitempty"`
}

// embeddingsFromHit returns hit's embeddings, preferring the "docvalue_fields"
// retrieval API over _source. Indices created from the July 2026 templates
// excluded "embeddings" from _source (api#312 step 2; undone in ingex#444). For
// those, Source.Embeddings is empty and the vectors are only recoverable via
// "docvalue_fields", which reads doc values directly and — unlike "fields" —
// never falls back to decompressing _source (that fallback is what silently
// breaks "fields" once _source excludes the field; see
// greenearth-social/api#325).
func embeddingsFromHit(hit Hit) map[string][]float32 {
	embeddings := make(map[string][]float32, len(hit.Fields))
	for name, raw := range hit.Fields {
		modelName, ok := strings.CutPrefix(name, "embeddings.")
		if !ok {
			continue
		}
		var values [][]float32
		if err := json.Unmarshal(raw, &values); err != nil || len(values) == 0 {
			continue
		}
		embeddings[modelName] = values[0]
	}
	if len(embeddings) > 0 {
		return embeddings
	}
	return hit.Source.Embeddings
}

// PostData represents the _source field of a search hit
type PostData struct {
	AtURI                  string               `json:"at_uri"`
	AuthorDID              string               `json:"author_did"`
	Content                string               `json:"content"`
	CreatedAt              string               `json:"created_at"`
	ThreadRootPost         string               `json:"thread_root_post,omitempty"`
	ThreadParentPost       string               `json:"thread_parent_post,omitempty"`
	QuotePost              string               `json:"quote_post,omitempty"`
	Embeddings             map[string][]float32 `json:"embeddings,omitempty"`
	PostEmbeddingModelUUID string               `json:"ge_post_embedding_model_uuid,omitempty"`
	IndexedAt              string               `json:"indexed_at"`
	LikeCount              int                  `json:"like_count"`
	Media                  []MediaItem          `json:"media,omitempty"`
	ContainsImages         bool                 `json:"contains_images"`
	ContainsVideo          bool                 `json:"contains_video"`
	ImageCount             int                  `json:"image_count"`
	VideoCount             int                  `json:"video_count"`
	MediaCount             int                  `json:"media_count"`
	ExternalEmbed          *ExternalEmbed       `json:"external_embed,omitempty"`

	// See PostDoc for selected-score provenance and per-scorer status semantics.
	PerspectiveScores        map[string]float64 `json:"perspective_scores,omitempty"`
	CombinedPerspectiveScore *float64           `json:"combined_perspective_score,omitempty"`
	PerspectiveScoredAt      string             `json:"perspective_scored_at,omitempty"`

	CombinedPerspectiveScoreMetadata *CombinedPerspectiveScoreMetadata `json:"combined_perspective_score_metadata,omitempty"`

	ConstructiveScores   map[string]float64 `json:"constructive_scores,omitempty"`
	ConstructiveModelID  string             `json:"constructive_model_id,omitempty"`
	ConstructiveScoredAt string             `json:"constructive_scored_at,omitempty"`

	Language string `json:"language,omitempty"`
}

// LikeData represents the _source field of a like search hit
type LikeData struct {
	AtURI      string `json:"at_uri"`
	SubjectURI string `json:"subject_uri"`
	AuthorDID  string `json:"author_did"`
	CreatedAt  string `json:"created_at"`
	IndexedAt  string `json:"indexed_at"`
}

// LikeHit represents a single like search hit
type LikeHit struct {
	Index  string        `json:"_index"`
	ID     string        `json:"_id"`
	Score  float64       `json:"_score"`
	Sort   []interface{} `json:"sort,omitempty"`
	Source LikeData      `json:"_source"`
}

// LikeHits contains the like search results
type LikeHits struct {
	Total    TotalHits `json:"total"`
	MaxScore float64   `json:"max_score"`
	Hits     []LikeHit `json:"hits"`
}

// LikeSearchResponse represents the response from an Elasticsearch like search query
type LikeSearchResponse struct {
	Took     int        `json:"took"`
	TimedOut bool       `json:"timed_out"`
	Shards   ShardsInfo `json:"_shards"`
	Hits     LikeHits   `json:"hits"`
}

// FetchPosts queries Elasticsearch with pagination using search_after
// Parameters:
//   - client: Elasticsearch client
//   - logger: Logger for debug/error messages
//   - index: Index name to query
//   - startTime, endTime: optional time range filter on created_at field (RFC3339 format)
//   - afterCreatedAt, afterIndexedAt, afterAtURI: pagination cursors (all
//     required if any is provided)
//   - size: number of results to fetch (defaults to 1000 if 0)
//
// The sort must be a total order or paging silently loses documents: ES
// resumes strictly after the cursor, so when a page boundary falls inside a
// group of documents sharing a sort key, the rest of that group is skipped.
// created_at has second granularity and posts arrive in bursts, so ties are
// common. at_uri is unique, which makes the order total. The same defect was
// measured at 3-4% loss in FetchLikes and ~2% in the Perspective scan.
func FetchPosts(ctx context.Context, client *elasticsearch.Client, logger *IngestLogger, index string, startTime string, endTime string, afterCreatedAt string, afterIndexedAt string, afterAtURI string, size int) (SearchResponse, error) {
	var response SearchResponse

	if size <= 0 {
		size = 1000
	}

	// Build query based on whether time range is specified
	var queryClause map[string]interface{}
	if startTime != "" || endTime != "" {
		rangeQuery := map[string]interface{}{}
		if startTime != "" {
			rangeQuery["gte"] = startTime
		}
		if endTime != "" {
			rangeQuery["lte"] = endTime
		}
		queryClause = map[string]interface{}{
			"range": map[string]interface{}{
				"created_at": rangeQuery,
			},
		}
	} else {
		queryClause = map[string]interface{}{
			"match_all": map[string]interface{}{},
		}
	}

	query := map[string]interface{}{
		"query": queryClause,
		"sort": []interface{}{
			map[string]interface{}{"created_at": "asc"},
			map[string]interface{}{"indexed_at": "asc"},
			map[string]interface{}{"at_uri": "asc"},
		},
		"size": size,
		// Older posts/replies indices may exclude "embeddings" from _source (the
		// templates did until ingex#444). Use docvalue_fields, not fields: fields
		// falls back to decompressing _source for dense_vector on this ES version,
		// so it silently returns nothing for those indices (see api#325).
		"docvalue_fields": []interface{}{"embeddings.*"},
	}

	if afterCreatedAt != "" && afterIndexedAt != "" && afterAtURI != "" {
		query["search_after"] = []interface{}{afterCreatedAt, afterIndexedAt, afterAtURI}
	}

	queryJSON, err := json.Marshal(query)
	if err != nil {
		return response, fmt.Errorf("failed to marshal query: %w", err)
	}

	logger.Debug("Executing search query on index '%s': %s", index, string(queryJSON))

	start := time.Now()
	res, err := client.Search(
		client.Search.WithContext(ctx),
		client.Search.WithIndex(index),
		client.Search.WithBody(bytes.NewReader(queryJSON)),
	)
	logger.Metric("es.fetch_posts.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		return response, fmt.Errorf("search request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close search response body: %v", err)
		}
	}()

	if res.IsError() {
		return response, fmt.Errorf("search request returned error: %s", res.String())
	}

	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return response, fmt.Errorf("failed to parse search response: %w", err)
	}

	logger.Metric("es.fetch_posts.took_ms", float64(response.Took))
	logger.Debug("Search returned %d hits (total: %d)", len(response.Hits.Hits), response.Hits.Total.Value)

	return response, nil
}

// FetchLikes queries Elasticsearch for likes with pagination using search_after.
// The at_uri cursor is a unique tie-breaker for likes that share created_at and
// indexed_at; without it, Elasticsearch can skip the remainder of a timestamp
// tie when a page ends in the middle of that tie.
func FetchLikes(ctx context.Context, client *elasticsearch.Client, logger *IngestLogger, index string, startTime string, endTime string, afterCreatedAt string, afterIndexedAt string, afterAtURI string, size int) (LikeSearchResponse, error) {
	var response LikeSearchResponse

	if size <= 0 {
		size = 1000
	}

	// Build query based on whether time range is specified
	var queryClause map[string]interface{}
	if startTime != "" || endTime != "" {
		rangeQuery := map[string]interface{}{}
		if startTime != "" {
			rangeQuery["gte"] = startTime
		}
		if endTime != "" {
			rangeQuery["lte"] = endTime
		}
		queryClause = map[string]interface{}{
			"range": map[string]interface{}{
				"created_at": rangeQuery,
			},
		}
	} else {
		queryClause = map[string]interface{}{
			"match_all": map[string]interface{}{},
		}
	}

	query := map[string]interface{}{
		"query": queryClause,
		"sort": []interface{}{
			map[string]interface{}{"created_at": "asc"},
			map[string]interface{}{"indexed_at": "asc"},
			map[string]interface{}{"at_uri": "asc"},
		},
		"size": size,
	}

	if afterCreatedAt != "" && afterIndexedAt != "" && afterAtURI != "" {
		query["search_after"] = []interface{}{afterCreatedAt, afterIndexedAt, afterAtURI}
	}

	queryJSON, err := json.Marshal(query)
	if err != nil {
		return response, fmt.Errorf("failed to marshal query: %w", err)
	}

	logger.Debug("Executing like search query on index '%s': %s", index, string(queryJSON))

	start := time.Now()
	res, err := client.Search(
		client.Search.WithContext(ctx),
		client.Search.WithIndex(index),
		client.Search.WithBody(bytes.NewReader(queryJSON)),
	)
	logger.Metric("es.fetch_likes.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		return response, fmt.Errorf("like search request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close like search response body: %v", err)
		}
	}()

	if res.IsError() {
		return response, fmt.Errorf("like search request returned error: %s", res.String())
	}

	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return response, fmt.Errorf("failed to parse like search response: %w", err)
	}

	logger.Metric("es.fetch_likes.took_ms", float64(response.Took))
	logger.Debug("Like search returned %d hits (total: %d)", len(response.Hits.Hits), response.Hits.Total.Value)

	return response, nil
}

// InferenceSource represents the _source field of an inference document in Elasticsearch
type InferenceSource struct {
	AtURI      string          `json:"at_uri"`
	Inferences json.RawMessage `json:"inferences"`
	IndexedAt  string          `json:"indexed_at"`
}

// InferenceHit represents a single inference search hit
type InferenceHit struct {
	ID     string          `json:"_id"`
	Sort   []interface{}   `json:"sort,omitempty"`
	Source InferenceSource `json:"_source"`
}

// InferenceHits contains the inference search results
type InferenceHits struct {
	Total    TotalHits      `json:"total"`
	MaxScore float64        `json:"max_score"`
	Hits     []InferenceHit `json:"hits"`
}

// InferenceSearchResponse represents the response from an Elasticsearch inference search query
type InferenceSearchResponse struct {
	Took     int           `json:"took"`
	TimedOut bool          `json:"timed_out"`
	Shards   ShardsInfo    `json:"_shards"`
	Hits     InferenceHits `json:"hits"`
}

// FetchInferencesByAtURIs fetches inference documents from Elasticsearch by at_uri values.
// Uses a terms query; caller should batch atURIs to ExtractFetchSize chunks.
func FetchInferencesByAtURIs(ctx context.Context, client *elasticsearch.Client, logger *IngestLogger,
	indexName string, atURIs []string) (InferenceSearchResponse, error) {

	var response InferenceSearchResponse

	query := map[string]interface{}{
		"query": map[string]interface{}{
			"terms": map[string]interface{}{
				"at_uri": atURIs,
			},
		},
		"size": len(atURIs),
	}

	queryJSON, err := json.Marshal(query)
	if err != nil {
		return response, fmt.Errorf("failed to marshal query: %w", err)
	}

	logger.Debug("Executing inference by-at-uri query on index '%s': %d URIs", indexName, len(atURIs))

	start := time.Now()
	res, err := client.Search(
		client.Search.WithContext(ctx),
		client.Search.WithIndex(indexName),
		client.Search.WithBody(bytes.NewReader(queryJSON)),
	)
	logger.Metric("es.fetch_inferences_by_at_uris.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		return response, fmt.Errorf("inference search request failed: %w", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			logger.Error("Failed to close inference search response body: %v", err)
		}
	}()

	if res.IsError() {
		return response, fmt.Errorf("inference search request returned error: %s", res.String())
	}

	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return response, fmt.Errorf("failed to parse inference search response: %w", err)
	}

	logger.Metric("es.fetch_inferences_by_at_uris.took_ms", float64(response.Took))
	logger.Debug("Inference search returned %d hits", len(response.Hits.Hits))

	return response, nil
}
