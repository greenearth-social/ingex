package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/elastic/go-elasticsearch/v9"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/did"
	"github.com/greenearth/ingest/internal/perspective"
)

// bulkRecorder is an Elasticsearch that accepts bulk writes and keeps them.
type bulkRecorder struct {
	mu    sync.Mutex
	posts []common.PostDoc
}

func (b *bulkRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	scanner := bufio.NewScanner(r.Body)
	scanner.Buffer(nil, 1<<20)
	for i := 0; scanner.Scan(); i++ {
		if i%2 == 0 {
			continue
		}
		var doc common.PostDoc
		_ = json.Unmarshal(scanner.Bytes(), &doc)
		b.posts = append(b.posts, doc)
	}
	w.Header().Set("X-Elastic-Product", "Elasticsearch")
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"took":1,"errors":false,"items":[]}`)
}

// indexWith runs one batch of posts through indexDocuments against the two
// scoring services and returns what reached Elasticsearch.
func indexWith(t *testing.T, ctx context.Context, perspectiveAPI, didAPI http.HandlerFunc, texts ...string) []common.PostDoc {
	t.Helper()
	logger := common.NewLogger(false)
	recorder := &bulkRecorder{}
	esServer := httptest.NewServer(recorder)
	t.Cleanup(esServer.Close)
	esClient, err := elasticsearch.New(elasticsearch.WithAddresses(esServer.URL))
	if err != nil {
		t.Fatal(err)
	}
	perspectiveServer := httptest.NewServer(perspectiveAPI)
	t.Cleanup(perspectiveServer.Close)
	didServer := httptest.NewServer(didAPI)
	t.Cleanup(didServer.Close)

	scorer := perspective.NewBatchScorer(perspective.NewClient(perspective.ClientConfig{
		Host: perspectiveServer.URL, APIKey: "k", Timeout: 2 * time.Second, MaxRetries: 2, MaxConnections: 8,
	}, logger), 1000, 8, perspective.QuotaWait, logger)
	scorer.SetIndexReady(true)
	didScorer := did.NewBatchScorer(did.NewClient(did.ClientConfig{
		Host: didServer.URL, APIKey: "k", Timeout: 2 * time.Second, MaxRetries: 2, MaxConnections: 4,
	}, logger), did.BatchConfig{TextsPerSecond: 1000, Burst: 1000, ChunkSize: 4, MaxConcurrency: 4}, logger)
	didScorer.SetIndexReady(true)

	msgs := make([]common.MegaStreamMessage, len(texts))
	for i, text := range texts {
		uri := fmt.Sprintf("at://did:plc:abc/app.bsky.feed.post/%d", i)
		msgs[i] = common.NewMegaStreamMessage(uri, "did:plc:abc", fmt.Sprintf(
			`{"message":{"commit":{"operation":"create","record":{"text":%q,"createdAt":"2026-12-28T00:00:00Z"}}}}`, text),
			"{}", logger)
	}
	if got := indexDocuments(ctx, msgs, esClient, nil, scorer, didScorer, false, logger, "test"); got != len(texts) {
		t.Errorf("indexed %d posts, want all %d", got, len(texts))
	}
	return recorder.posts
}

// perspectiveEnglishOnly scores text at zero, and declines text starting "ja:"
// for any request that goes beyond the multilingual attributes.
func perspectiveEnglishOnly(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Comment struct {
			Text string `json:"text"`
		} `json:"comment"`
		RequestedAttributes map[string]any `json:"requestedAttributes"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if strings.HasPrefix(req.Comment.Text, "ja:") && len(req.RequestedAttributes) > len(perspective.MultilingualAttributes) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"details":[{"errorType":"LANGUAGE_NOT_SUPPORTED_BY_ATTRIBUTE"}]}}`)
		return
	}
	scores := map[string]any{}
	for name := range req.RequestedAttributes {
		scores[name] = map[string]any{"summaryScore": map[string]any{"value": 0.0}}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"attributeScores": scores})
}

func didWorking(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Texts      []string `json:"texts"`
		Attributes []string `json:"attributes"`
		Model      string   `json:"model"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	scores := make([]map[string]float64, len(req.Texts))
	for i := range scores {
		scores[i] = map[string]float64{}
		for _, name := range req.Attributes {
			scores[i][name] = 0.25
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"scores": scores, "model": req.Model})
}

func down(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }

func modelOf(doc common.PostDoc) string {
	if doc.CombinedPerspectiveScoreMetadata == nil {
		return ""
	}
	return doc.CombinedPerspectiveScoreMetadata.ModelID
}

func TestIndexDocumentsStoresBothScorersResults(t *testing.T) {
	docs := indexWith(t, t.Context(), perspectiveEnglishOnly, didWorking, "hello", "ja:text")
	if len(docs) != 2 {
		t.Fatalf("indexed %d posts, want 2", len(docs))
	}
	for _, doc := range docs {
		if len(doc.ConstructiveScores) != 15 || doc.ConstructiveModelID != did.DefaultModel || doc.ConstructiveScoredAt == "" {
			t.Errorf("%s is missing DiD's scores", doc.AtURI)
		}
		if modelOf(doc) != did.DefaultModel {
			t.Errorf("%q took its combined score from %q, want %q", doc.Content, modelOf(doc), did.DefaultModel)
		}
	}
}

func TestIndexDocumentsScoresWhenPerspectiveIsDown(t *testing.T) {
	for _, doc := range indexWith(t, t.Context(), down, didWorking, "a", "b", "c") {
		if modelOf(doc) != did.DefaultModel || doc.PerspectiveScoredAt != "" {
			t.Errorf("combined score from %q, perspective_scored_at %q", modelOf(doc), doc.PerspectiveScoredAt)
		}
	}
}

func TestIndexDocumentsDoesNotFallBackToPerspective(t *testing.T) {
	for _, doc := range indexWith(t, t.Context(), perspectiveEnglishOnly, down, "a", "b") {
		if modelOf(doc) != "" || doc.CombinedPerspectiveScore != nil || len(doc.PerspectiveScores) == 0 {
			t.Errorf("want Perspective's raw scores and no combined score, got %+v", doc)
		}
	}
}

func TestIndexDocumentsStillIndexesWhenBothScorersHang(t *testing.T) {
	released := make(chan struct{})
	hang := func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-released:
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	docs := func() []common.PostDoc {
		defer close(released) // indexWith's servers wait for their handlers when they close
		return indexWith(t, ctx, hang, hang, "a", "b", "c")
	}()
	if len(docs) != 3 {
		t.Fatalf("indexed %d posts, want 3", len(docs))
	}
	for _, doc := range docs {
		if doc.CombinedPerspectiveScore != nil || doc.PerspectiveScoredAt != "" || doc.ConstructiveScoredAt != "" {
			t.Errorf("an unscored post carries scoring fields: %+v", doc)
		}
	}
}
