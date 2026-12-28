package perspective

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/greenearth/ingest/internal/common"
)

func manyInputs(n int) []ScoreInput {
	inputs := make([]ScoreInput, n)
	for i := range inputs {
		inputs[i] = ScoreInput{AtURI: strconv.Itoa(i), Content: "text"}
	}
	return inputs
}

// Perspective is due to shut down for good. Whatever it answers with then, a
// batch must stop asking after a few posts, and leave the rest unstamped.
func TestScoringStopsAskingOnceTheAPIStopsAnswering(t *testing.T) {
	for name, status := range map[string]int{
		"gone":        http.StatusGone,
		"forbidden":   http.StatusForbidden,
		"unavailable": http.StatusServiceUnavailable,
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			server := scoringServer(t, func(_ string, w http.ResponseWriter) {
				calls.Add(1)
				w.WriteHeader(status)
			})
			results := testScorer(server.URL, 10000, QuotaWait).Score(t.Context(), manyInputs(300))

			// Calls already in flight when the breaker opens still land.
			if got := calls.Load(); got > breakerThreshold+8 {
				t.Errorf("made %d calls to a dead API, want about %d", got, breakerThreshold)
			}
			skipped := 0
			for _, result := range results {
				if result.Outcome == OutcomeSkipped && errors.Is(result.Err, common.ErrCircuitOpen) {
					skipped++
				}
			}
			if skipped < 270 {
				t.Errorf("only %d of 300 posts were skipped without a call", skipped)
			}
		})
	}
}

// An API that accepts connections and never answers is the expensive kind of
// outage: every attempt costs a full timeout.
func TestHangingAPIOpensTheBreakerWithinOneBatch(t *testing.T) {
	released := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-released:
		}
	}))
	defer server.Close()
	defer close(released)

	logger := common.NewLogger(false)
	client := NewClient(ClientConfig{
		Host: server.URL, APIKey: "k", Timeout: 100 * time.Millisecond,
		MaxRetries: 2, RetryBaseDelay: time.Millisecond, MaxConnections: 32,
	}, logger)
	scorer := NewBatchScorer(client, 10000, 32, QuotaWait, logger)

	start := time.Now()
	scorer.Score(t.Context(), manyInputs(500))
	// Without the breaker: 500 posts x 3 attempts x 100ms / 32 = 4.7s.
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("a hanging API held the batch for %v", elapsed)
	}
	if !client.Unavailable() {
		t.Error("timeouts did not open the breaker")
	}
}

func TestUnsupportedLanguagesAreNotAnOutage(t *testing.T) {
	server := scoringServer(t, func(_ string, w http.ResponseWriter) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"details":[{"errorType":"LANGUAGE_NOT_SUPPORTED_BY_ATTRIBUTE"}]}}`))
	})
	scorer := testScorer(server.URL, 10000, QuotaWait)
	for _, result := range scorer.Score(t.Context(), manyInputs(100)) {
		if result.Outcome != OutcomeUnsupportedLanguage {
			t.Fatalf("outcome = %v, want OutcomeUnsupportedLanguage", result.Outcome)
		}
	}
}

func TestBackfillStopsWhenTheAPIDoes(t *testing.T) {
	server := scoringServer(t, func(_ string, w http.ResponseWriter) { w.WriteHeader(http.StatusGone) })
	uris := make([]string, 9)
	for i := range uris {
		uris[i] = "at://did:plc:a/app.bsky.feed.post/" + strconv.Itoa(i)
	}
	es := &fakeES{pages: [][]string{uris, uris, uris, uris, uris, uris}}
	_, err := Backfill(t.Context(), es.client(t), common.NewLogger(false),
		testScorer(server.URL, 10000, QuotaWait), BackfillConfig{SourceIndex: "posts_recent", PageSize: 9}, false)
	if !errors.Is(err, common.ErrCircuitOpen) {
		t.Errorf("err = %v, want ErrCircuitOpen", err)
	}
	if es.pageIndex > 4 {
		t.Errorf("scanned %d pages against a dead API", es.pageIndex)
	}
}
