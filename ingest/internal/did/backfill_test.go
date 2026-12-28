package did

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/elastic/go-elasticsearch/v9"

	"github.com/greenearth/ingest/internal/common"
)

// fakeES serves canned scan pages and records what is written, by post.
type fakeES struct {
	pages    [][]string // hits, as JSON
	unmapped string     // an index that lacks the score fields
	scans    []string
	written  map[string]writtenPost
}

type writtenPost struct {
	index string
	doc   map[string]json.RawMessage
}

func hit(index, id, content, extra string) string {
	return fmt.Sprintf(`{"_index":%q,"_source":{"at_uri":"at://did:plc:a/app.bsky.feed.post/%s","content":%q,`+
		`"created_at":"2026-12-28T00:00:00Z","indexed_at":"2026-12-28T00:00:01Z"%s}}`, index, id, content, extra)
}

func (f *fakeES) client(t *testing.T) *elasticsearch.Client {
	t.Helper()
	f.written = map[string]writtenPost{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		switch {
		case strings.Contains(r.URL.Path, "/_mapping/field/"):
			index := strings.Trim(strings.Split(r.URL.Path, "/_mapping")[0], "/")
			mappings := map[string]any{}
			for field, kind := range RequiredIndexFields {
				if index != f.unmapped {
					leaf := field[strings.LastIndex(field, ".")+1:]
					mappings[field] = map[string]any{"mapping": map[string]any{leaf: map[string]any{"type": kind}}}
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{index: map[string]any{"mappings": mappings}})
		case strings.HasSuffix(r.URL.Path, "/_bulk"):
			lines := strings.Split(strings.TrimSpace(string(body)), "\n")
			for i := 0; i < len(lines); i += 2 {
				var action struct {
					Update struct {
						Index string `json:"_index"`
						ID    string `json:"_id"`
					} `json:"update"`
				}
				var update struct {
					Doc map[string]json.RawMessage `json:"doc"`
				}
				_ = json.Unmarshal([]byte(lines[i]), &action)
				_ = json.Unmarshal([]byte(lines[i+1]), &update)
				id := action.Update.ID[strings.LastIndex(action.Update.ID, "/")+1:]
				f.written[id] = writtenPost{index: action.Update.Index, doc: update.Doc}
			}
			items := strings.TrimSuffix(strings.Repeat(`{"update":{"status":200}},`, len(lines)/2), ",")
			_, _ = io.WriteString(w, `{"took":1,"errors":false,"items":[`+items+`]}`)
		default:
			f.scans = append(f.scans, string(body))
			var hits []string
			if len(f.scans) <= len(f.pages) {
				hits = f.pages[len(f.scans)-1]
			}
			_, _ = io.WriteString(w, `{"hits":{"hits":[`+strings.Join(hits, ",")+`]}}`)
		}
	}))
	t.Cleanup(server.Close)
	client, err := elasticsearch.New(elasticsearch.WithAddresses(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func runBackfill(t *testing.T, es *fakeES, host string, pageSize int, dryRun bool) (BackfillStats, error) {
	t.Helper()
	since := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	// The mapping gate stays closed: the backfill does its own check.
	scorer := NewBatchScorer(testClient(host, 0), BatchConfig{TextsPerSecond: 10000, ChunkSize: 1, MaxConcurrency: 1},
		common.NewLogger(false))
	return Backfill(t.Context(), es.client(t), common.NewLogger(false), scorer, BackfillConfig{
		SourceIndex: "posts_recent", Since: since, Until: since.Add(time.Hour), PageSize: pageSize,
	}, dryRun)
}

func workingService(t *testing.T) string {
	t.Helper()
	return fakeService(t, func(w http.ResponseWriter, _ *http.Request, req scoreRequest) {
		scoreByText(w, req, func(string) float64 { return 0.25 })
	}).URL
}

func TestBackfillFillsOnlyWhatIsMissing(t *testing.T) {
	es := &fakeES{pages: [][]string{
		{
			hit("posts-w52", "none", "Thanks for explaining, I hadn't thought of that.", ""),
			hit("posts-w53", "scored", "text", `,"combined_perspective_score":0`),
		},
		{hit("posts-w53", "empty", " ", "")},
	}}
	stats, err := runBackfill(t, es, workingService(t), 2, false)
	if err != nil {
		t.Fatalf("Backfill: %v", err)
	}
	if want := (BackfillStats{Scanned: 3, Scored: 2, Unscorable: 1, Combined: 1, Updated: 3, Pages: 2}); stats != want {
		t.Errorf("stats = %+v, want %+v", stats, want)
	}
	if !strings.Contains(es.scans[0], `"indexed_at":{"gte":"2026-12-28T00:00:00Z","lt":"2026-12-28T01:00:00Z"}`) {
		t.Errorf("scan is not bounded by the window: %s", es.scans[0])
	}

	none := es.written["none"]
	if none.index != "posts-w52" || es.written["scored"].index != "posts-w53" {
		t.Error("posts were not written to the index each lives in")
	}
	if string(none.doc["combined_perspective_score_metadata"]) != `{"model_id":"keepmesane-v1","data_complete":true}` ||
		none.doc["combined_perspective_score"] == nil || none.doc["constructive_scores"] == nil {
		t.Errorf("unscored post was written as %s", none.doc)
	}
	// Without it the api would ignore the score just written.
	if string(none.doc["language"]) != `"en"` {
		t.Errorf("language = %s, want en", none.doc["language"])
	}
	scored := es.written["scored"].doc
	if scored["constructive_scores"] == nil || string(scored["constructive_model_id"]) != `"keepmesane-v1"` {
		t.Errorf("already combined post lacks DiD's scores: %s", scored)
	}
	if scored["combined_perspective_score"] != nil || scored["combined_perspective_score_metadata"] != nil {
		t.Errorf("Perspective's combined score was overwritten: %s", scored)
	}
	empty := es.written["empty"].doc
	if len(empty) != 2 || empty["constructive_scored_at"] == nil || string(empty["language"]) != `"und"` {
		t.Errorf("a post with no text must be stamped and gain no scores: %s", empty)
	}
}

func TestBackfillStopsWhenTheServiceDoes(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		want   error
	}{
		"down":       {http.StatusServiceUnavailable, common.ErrCircuitOpen},
		"over quota": {http.StatusTooManyRequests, ErrRateLimited},
	} {
		t.Run(name, func(t *testing.T) {
			answered := 0
			server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, req scoreRequest) {
				if answered++; answered == 1 {
					scoreByText(w, req, func(string) float64 { return 0.25 })
					return
				}
				w.WriteHeader(tc.status)
			})
			page := make([]string, 10)
			for i := range page {
				page[i] = hit("posts-w53", fmt.Sprint(i), "text", "")
			}
			es := &fakeES{pages: [][]string{page, page, page}}
			_, err := runBackfill(t, es, server.URL, 10, false)
			if !errors.Is(err, tc.want) {
				t.Errorf("err = %v, want %v", err, tc.want)
			}
			if len(es.scans) != 1 {
				t.Errorf("scanned %d pages, want to stop after the first", len(es.scans))
			}
			if len(es.written) != 1 {
				t.Errorf("wrote %d posts, want the one that was scored first", len(es.written))
			}
		})
	}
}

func TestBackfillRefusesAnIndexWithoutTheMappings(t *testing.T) {
	es := &fakeES{unmapped: "posts-w40", pages: [][]string{{hit("posts-w40", "old", "text", "")}}}
	_, err := runBackfill(t, es, workingService(t), 10, false)
	if err == nil || !strings.Contains(err.Error(), "posts-w40") {
		t.Errorf("err = %v, want it to name the index", err)
	}
	if len(es.written) != 0 {
		t.Error("wrote to an index that does not map the fields")
	}
}

func TestBackfillDryRunWritesNothing(t *testing.T) {
	es := &fakeES{pages: [][]string{{hit("posts-w53", "a", "text", "")}}}
	stats, err := runBackfill(t, es, workingService(t), 10, true)
	if err != nil || stats.Scored != 1 || stats.Updated != 0 || len(es.written) != 0 {
		t.Errorf("stats = %+v, err = %v, wrote %d", stats, err, len(es.written))
	}
}
