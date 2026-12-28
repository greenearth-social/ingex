package did

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/perspective"
)

// fullScores is a complete attribute set, every attribute at value.
func fullScores(value float64) map[string]float64 {
	scores := make(map[string]float64)
	for _, key := range perspective.StorageKeys() {
		scores[key] = value
	}
	return scores
}

// fakeService runs a DiD stand-in. respond gets the decoded request.
func fakeService(t *testing.T, respond func(w http.ResponseWriter, r *http.Request, req scoreRequest)) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req scoreRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("failed to decode request: %v", err)
		}
		respond(w, r, req)
	}))
	t.Cleanup(server.Close)
	return server
}

// scoreByText answers with every attribute set to value(text).
func scoreByText(w http.ResponseWriter, req scoreRequest, value func(string) float64) {
	response := scoreResponse{Model: req.Model}
	for _, text := range req.Texts {
		response.Scores = append(response.Scores, fullScores(value(text)))
	}
	_ = json.NewEncoder(w).Encode(response)
}

func testClient(host string, retries int) *Client {
	return NewClient(ClientConfig{
		Host: host, APIKey: "key", Timeout: 2 * time.Second,
		MaxRetries: retries, RetryBaseDelay: time.Millisecond, MaxConnections: 4,
	}, common.NewLogger(false))
}

func TestScoreSendsTheRequestTheServiceDocuments(t *testing.T) {
	server := fakeService(t, func(w http.ResponseWriter, r *http.Request, req scoreRequest) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/score" {
			t.Errorf("request = %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer key" {
			t.Errorf("Authorization = %q", got)
		}
		if req.Model != "keepmesane-v1" {
			t.Errorf("model = %q, want the pinned version", req.Model)
		}
		if len(req.Attributes) != 15 {
			t.Errorf("requested %d attributes, want the 15 the combined score uses", len(req.Attributes))
		}
		scoreByText(w, req, func(text string) float64 { return float64(len(text)) / 10 })
	})

	scores, model, err := testClient(server.URL, 0).Score(t.Context(), []string{"a", "bbb", "cc"})
	if err != nil {
		t.Fatalf("Score: %v", err)
	}
	if model != "keepmesane-v1" {
		t.Errorf("model = %q", model)
	}
	for i, want := range []float64{0.1, 0.3, 0.2} {
		if scores[i]["toxicity"] != want {
			t.Errorf("text %d scored %v, want %v: results are out of order", i, scores[i]["toxicity"], want)
		}
	}
}

func TestScoreRejectsResponsesItCannotAttach(t *testing.T) {
	partial := fullScores(0.5)
	delete(partial, "threat")
	for name, response := range map[string]scoreResponse{
		"too few scores":    {Model: "m", Scores: []map[string]float64{fullScores(0.5)}},
		"too many scores":   {Model: "m", Scores: []map[string]float64{fullScores(0.5), fullScores(0.5), fullScores(0.5)}},
		"missing attribute": {Model: "m", Scores: []map[string]float64{fullScores(0.5), partial}},
		"no model":          {Scores: []map[string]float64{fullScores(0.5), fullScores(0.5)}},
	} {
		t.Run(name, func(t *testing.T) {
			server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, _ scoreRequest) {
				_ = json.NewEncoder(w).Encode(response)
			})
			if _, _, err := testClient(server.URL, 0).Score(t.Context(), []string{"a", "b"}); err == nil {
				t.Error("accepted a response that does not match the request")
			}
		})
	}
}

func TestScoreTruncatesOverLongText(t *testing.T) {
	// Multi-byte, so that cutting by bytes would split a character.
	long := strings.Repeat("é", maxTextRunes+500)
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, req scoreRequest) {
		if got := utf8.RuneCountInString(req.Texts[0]); got != maxTextRunes {
			t.Errorf("sent %d characters, want %d", got, maxTextRunes)
		}
		if strings.Trim(req.Texts[0], "é") != "" {
			t.Error("truncation split a character")
		}
		if req.Texts[1] != "short" {
			t.Errorf("a short text was altered: %q", req.Texts[1])
		}
		scoreByText(w, req, func(string) float64 { return 0.5 })
	})
	if _, _, err := testClient(server.URL, 0).Score(t.Context(), []string{long, "short"}); err != nil {
		t.Fatalf("Score: %v", err)
	}
}

func TestScoreRetriesUnavailable(t *testing.T) {
	var calls atomic.Int32
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, req scoreRequest) {
		if calls.Add(1) < 3 {
			http.Error(w, `{"status":"UNAVAILABLE"}`, http.StatusServiceUnavailable)
			return
		}
		scoreByText(w, req, func(string) float64 { return 0.5 })
	})
	if _, _, err := testClient(server.URL, 2).Score(t.Context(), []string{"a"}); err != nil {
		t.Fatalf("Score: %v", err)
	}
	if calls.Load() != 3 {
		t.Errorf("made %d calls, want 3", calls.Load())
	}
}

func TestScoreDoesNotRetryRejectedRequests(t *testing.T) {
	var calls atomic.Int32
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, _ scoreRequest) {
		calls.Add(1)
		http.Error(w, `{"status":"UNAUTHENTICATED"}`, http.StatusUnauthorized)
	})
	if _, _, err := testClient(server.URL, 3).Score(t.Context(), []string{"a"}); err == nil {
		t.Fatal("want an error for a rejected key")
	}
	if calls.Load() != 1 {
		t.Errorf("made %d calls, want 1", calls.Load())
	}
}

func TestScoreWaitsAsLongAsRetryAfterSays(t *testing.T) {
	var calls atomic.Int32
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, req scoreRequest) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "0.2")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		scoreByText(w, req, func(string) float64 { return 0.5 })
	})
	start := time.Now()
	if _, _, err := testClient(server.URL, 1).Score(t.Context(), []string{"a"}); err != nil {
		t.Fatalf("Score: %v", err)
	}
	if waited := time.Since(start); waited < 200*time.Millisecond {
		t.Errorf("retried after %v, before the service said to", waited)
	}
}

func TestScoreDoesNotWaitPastItsDeadline(t *testing.T) {
	for name, retryAfter := range map[string]string{
		"longer than the deadline": "30",
		"a spent daily quota":      "40000",
	} {
		t.Run(name, func(t *testing.T) {
			server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, _ scoreRequest) {
				w.Header().Set("Retry-After", retryAfter)
				w.WriteHeader(http.StatusTooManyRequests)
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			start := time.Now()
			_, _, err := testClient(server.URL, 3).Score(ctx, []string{"a"})
			if !errors.Is(err, ErrRateLimited) {
				t.Errorf("err = %v, want ErrRateLimited", err)
			}
			if time.Since(start) > time.Second {
				t.Error("held the batch up for a retry it could never make")
			}
		})
	}
}

func TestClientPausesCallsDuringAnOutage(t *testing.T) {
	var calls atomic.Int32
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, _ scoreRequest) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	client := testClient(server.URL, 0)
	for range breakerThreshold + 5 {
		_, _, _ = client.Score(t.Context(), []string{"a"})
	}
	if calls.Load() != breakerThreshold {
		t.Errorf("made %d calls, want to stop at %d", calls.Load(), breakerThreshold)
	}
	if !client.Unavailable() {
		t.Error("client does not report the outage")
	}
	if _, _, err := client.Score(t.Context(), []string{"a"}); !errors.Is(err, common.ErrCircuitOpen) {
		t.Errorf("err = %v, want ErrCircuitOpen", err)
	}
}

// A 429 is a working service enforcing a shared limit. Pausing all calls for it
// would turn a short wait into a gap in the scores.
func TestRateLimitsDoNotCountAsAnOutage(t *testing.T) {
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, _ scoreRequest) {
		w.WriteHeader(http.StatusTooManyRequests)
	})
	client := testClient(server.URL, 0)
	for range breakerThreshold + 5 {
		_, _, _ = client.Score(t.Context(), []string{"a"})
	}
	if client.Unavailable() {
		t.Error("rate limiting opened the breaker")
	}
}

func TestParseRetryAfter(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"":                              0,
		"2":                             2 * time.Second,
		"0.42":                          420 * time.Millisecond,
		"-1":                            0,
		"Wed, 21 Oct 2026 07:28:00 GMT": 0,
		"1e300":                         24 * time.Hour,
	} {
		if got := parseRetryAfter(value); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", value, got, want)
		}
	}
}
