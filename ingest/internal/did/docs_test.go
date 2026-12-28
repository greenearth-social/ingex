package did

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/language"
	"github.com/greenearth/ingest/internal/perspective"
)

// testScorer has its mapping gate open and a budget that never binds.
func testScorer(host string, chunk int) *BatchScorer {
	scorer := NewBatchScorer(testClient(host, 0), BatchConfig{
		TextsPerSecond: 10000, Burst: 10000, ChunkSize: chunk, MaxConcurrency: 4,
	}, common.NewLogger(false))
	scorer.SetIndexReady(true)
	return scorer
}

func posts(contents ...string) []common.PostDoc {
	docs := make([]common.PostDoc, len(contents))
	for i, content := range contents {
		docs[i] = common.PostDoc{AtURI: "at://did:plc:a/app.bsky.feed.post/" + strconv.Itoa(i), Content: content}
	}
	return docs
}

func TestAttachScoresKeepsEachPostWithItsOwnScores(t *testing.T) {
	var mu sync.Mutex
	var sizes []int
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, req scoreRequest) {
		mu.Lock()
		sizes = append(sizes, len(req.Texts))
		mu.Unlock()
		if slices.ContainsFunc(req.Texts, func(s string) bool { return strings.TrimSpace(s) == "" }) {
			t.Error("sent an empty text")
		}
		scoreByText(w, req, func(text string) float64 {
			n, _ := strconv.Atoi(text)
			return float64(n) / 100
		})
	})

	// Empty posts in among the rest shift every later post's place in its chunk.
	contents := make([]string, 50)
	for i := range contents {
		if i%7 != 0 {
			contents[i] = strconv.Itoa(i)
		}
	}
	docs := posts(contents...)
	scored, unscorable, skipped, failed := AttachScores(t.Context(), testScorer(server.URL, 8), docs)
	if scored != 42 || unscorable != 8 || skipped != 0 || failed != 0 {
		t.Errorf("counts = %d, %d, %d, %d; want 42, 8, 0, 0", scored, unscorable, skipped, failed)
	}
	if slices.Max(sizes) > 8 || len(sizes) != 6 {
		t.Errorf("chunk sizes = %v, want 42 posts in six chunks of at most 8", sizes)
	}
	for i, doc := range docs {
		if doc.ConstructiveScoredAt == "" {
			t.Errorf("post %d is not stamped", i)
		}
		if i%7 == 0 {
			if doc.ConstructiveScores != nil || doc.ConstructiveModelID != "" {
				t.Errorf("post %d has no text but gained scores", i)
			}
			continue
		}
		if doc.ConstructiveScores["insult"] != float64(i)/100 || doc.ConstructiveModelID != DefaultModel {
			t.Errorf("post %d got scores %v from %q", i, doc.ConstructiveScores["insult"], doc.ConstructiveModelID)
		}
		if doc.CombinedPerspectiveScore != nil || doc.PerspectiveScoredAt != "" {
			t.Errorf("post %d: scoring must leave Perspective's fields alone", i)
		}
	}
}

func TestAttachScoresIsolatesAFailedChunk(t *testing.T) {
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, req scoreRequest) {
		if slices.Contains(req.Texts, "bad") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		scoreByText(w, req, func(string) float64 { return 0.5 })
	})
	docs := posts("a", "b", "bad", "c", "d", "e")
	scored, _, _, failed := AttachScores(t.Context(), testScorer(server.URL, 2), docs)
	if scored != 4 || failed != 2 {
		t.Errorf("scored %d, failed %d; want 4 and 2", scored, failed)
	}
	if docs[2].ConstructiveScoredAt != "" || docs[3].ConstructiveScoredAt != "" {
		t.Error("failed posts must stay unstamped so the backfill finds them")
	}
}

// The api scores posts that DiD missed here, but only English ones, so it needs
// the language most when DiD is down.
func TestAttachScoresSetsLanguageEvenWhenScoringFails(t *testing.T) {
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, _ scoreRequest) {
		w.WriteHeader(http.StatusBadRequest)
	})
	docs := posts("I hadn't thought of it that way, thanks for explaining.", "あなたの意見に感謝します。", "👍", "")
	_, unscorable, _, failed := AttachScores(t.Context(), testScorer(server.URL, 8), docs)
	if failed != 3 || unscorable != 1 {
		t.Errorf("failed %d, unscorable %d; want 3 and 1", failed, unscorable)
	}
	for i, want := range []string{"en", "ja", language.Undetermined, language.Undetermined} {
		if docs[i].Language != want {
			t.Errorf("post %d: language = %q, want %q", i, docs[i].Language, want)
		}
	}
}

func TestAttachScoresIsNoOpWithoutScorerOrMapping(t *testing.T) {
	docs := posts("a")
	AttachScores(t.Context(), nil, docs)

	server := fakeService(t, func(http.ResponseWriter, *http.Request, scoreRequest) {
		t.Error("scored while the index does not map the fields")
	})
	scorer := testScorer(server.URL, 8)
	scorer.SetIndexReady(false)
	AttachScores(t.Context(), scorer, docs)
	if docs[0].ConstructiveScoredAt != "" || docs[0].Language != "" {
		t.Error("post gained fields the index does not map")
	}
}

// The Elasticsearch write shares the batch deadline, so scoring must give up
// while there is still time for it.
func TestScoringLeavesTimeForTheWrite(t *testing.T) {
	released := make(chan struct{})
	server := fakeService(t, func(_ http.ResponseWriter, r *http.Request, _ scoreRequest) {
		select {
		case <-r.Context().Done():
		case <-released:
		}
	})
	defer close(released)

	// As the service does at startup: loading takes seconds under -race, which
	// would otherwise count against the deadline below.
	language.Preload()

	// Scoring may use half the deadline, so 1s should be left. Asking for only
	// half of that leaves room for a slow CI machine.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	docs := posts("a", "b")
	_, _, skipped, _ := AttachScores(ctx, testScorer(server.URL, 1), docs)
	if skipped != 2 {
		t.Errorf("skipped = %d, want 2", skipped)
	}
	if deadline, _ := ctx.Deadline(); time.Until(deadline) < 500*time.Millisecond {
		t.Errorf("only %v left for the write", time.Until(deadline))
	}
}

func TestRateLimitCountsTexts(t *testing.T) {
	server := fakeService(t, func(w http.ResponseWriter, _ *http.Request, req scoreRequest) {
		scoreByText(w, req, func(string) float64 { return 0.5 })
	})
	scorer := NewBatchScorer(testClient(server.URL, 0), BatchConfig{
		TextsPerSecond: 100, Burst: 10, ChunkSize: 10, MaxConcurrency: 4,
	}, common.NewLogger(false))
	scorer.SetIndexReady(true)

	// 40 texts: 10 from the burst, then 30 at 100/s. Counted as 4 requests
	// instead, nothing would wait.
	docs := posts(slices.Repeat([]string{"x"}, 40)...)
	start := time.Now()
	scored, _, _, _ := AttachScores(t.Context(), scorer, docs)
	if scored != 40 {
		t.Errorf("scored %d, want 40", scored)
	}
	if elapsed := time.Since(start); elapsed < 250*time.Millisecond {
		t.Errorf("finished in %v, faster than the limit allows", elapsed)
	}
}

func TestSelectCombinedScores(t *testing.T) {
	fromPerspective := func(doc common.PostDoc) common.PostDoc {
		score := 0.9
		doc.PerspectiveScores = fullScores(0.9)
		doc.CombinedPerspectiveScore = &score
		doc.CombinedPerspectiveScoreMetadata = &common.CombinedPerspectiveScoreMetadata{ModelID: "perspective", DataComplete: true}
		return doc
	}
	incomplete := fullScores(0.9)
	delete(incomplete, "threat")

	docs := []common.PostDoc{
		fromPerspective(common.PostDoc{AtURI: "both", Language: "en", ConstructiveScores: fullScores(0), ConstructiveModelID: DefaultModel}),
		fromPerspective(common.PostDoc{AtURI: "both, not English", Language: "fr", ConstructiveScores: fullScores(0), ConstructiveModelID: DefaultModel}),
		{AtURI: "DiD only", ConstructiveScores: fullScores(0), ConstructiveModelID: DefaultModel},
		// Perspective is no backup for DiD.
		fromPerspective(common.PostDoc{AtURI: "Perspective only", Language: "en"}),
		fromPerspective(common.PostDoc{AtURI: "incomplete", ConstructiveScores: incomplete, ConstructiveModelID: DefaultModel}),
		{AtURI: "neither"},
	}
	if got := SelectCombinedScores(docs); got != 3 {
		t.Errorf("%d posts have a combined score, want 3", got)
	}

	want := common.CombinedPerspectiveScoreMetadata{ModelID: DefaultModel, DataComplete: true}
	for _, doc := range docs[:3] {
		if doc.CombinedPerspectiveScore == nil || math.Abs(*doc.CombinedPerspectiveScore-0.5) > 1e-9 ||
			doc.CombinedPerspectiveScoreMetadata == nil || *doc.CombinedPerspectiveScoreMetadata != want {
			t.Errorf("%s: combined score is not DiD's: %+v", doc.AtURI, doc)
		}
	}
	for _, doc := range docs[3:] {
		if doc.CombinedPerspectiveScore != nil || doc.CombinedPerspectiveScoreMetadata != nil {
			t.Errorf("%s has a combined score", doc.AtURI)
		}
	}
	if len(docs[0].PerspectiveScores) != 15 {
		t.Error("Perspective's raw scores were lost")
	}
}

func TestCombinedScoreOfZeroIsStored(t *testing.T) {
	worst := make(map[string]float64)
	for _, key := range perspective.StorageKeys() {
		worst[key] = 0
	}
	for _, key := range []string{"fearmongering_experimental", "generalization_experimental", "scapegoating_experimental",
		"moral_outrage_experimental", "alienation_experimental", "toxicity", "identity_attack", "insult", "threat"} {
		worst[key] = 1
	}
	docs := []common.PostDoc{{ConstructiveScores: worst, ConstructiveModelID: DefaultModel}}
	SelectCombinedScores(docs)
	encoded, err := json.Marshal(docs[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"combined_perspective_score":0`) {
		t.Errorf("a combined score of zero was dropped: %s", encoded)
	}
}
