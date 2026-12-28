package common

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestPostScoreFieldsRoundTripToSearchHit(t *testing.T) {
	score := 0.0
	doc := PostDoc{
		PerspectiveScores:        map[string]float64{"toxicity": 0.2},
		CombinedPerspectiveScore: &score,
		PerspectiveScoredAt:      "2026-12-22T00:00:00Z",
		CombinedPerspectiveScoreMetadata: &CombinedPerspectiveScoreMetadata{
			ModelID:      "replacement-v1",
			DataComplete: false,
		},
		ConstructiveScores:   map[string]float64{"toxicity": 0.0},
		ConstructiveModelID:  "replacement-v1",
		ConstructiveScoredAt: "2026-12-22T01:00:00Z",
	}
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	var source map[string]json.RawMessage
	if err := json.Unmarshal(body, &source); err != nil {
		t.Fatal(err)
	}
	if string(source["combined_perspective_score"]) != "0" {
		t.Fatalf("combined score must remain a scalar, including zero: %s", body)
	}
	var metadata map[string]json.RawMessage
	if err := json.Unmarshal(source["combined_perspective_score_metadata"], &metadata); err != nil {
		t.Fatal(err)
	}
	if string(metadata["data_complete"]) != "false" {
		t.Errorf("false completeness must be explicit: %s", source["combined_perspective_score_metadata"])
	}

	var got PostData
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.CombinedPerspectiveScore == nil || *got.CombinedPerspectiveScore != score {
		t.Errorf("combined score = %v, want zero", got.CombinedPerspectiveScore)
	}
	if !reflect.DeepEqual(got.CombinedPerspectiveScoreMetadata, doc.CombinedPerspectiveScoreMetadata) {
		t.Errorf("metadata = %+v, want %+v", got.CombinedPerspectiveScoreMetadata, doc.CombinedPerspectiveScoreMetadata)
	}
	if !reflect.DeepEqual(got.PerspectiveScores, doc.PerspectiveScores) || got.PerspectiveScoredAt != doc.PerspectiveScoredAt {
		t.Errorf("Perspective fields changed in round trip: %+v", got)
	}
	if !reflect.DeepEqual(got.ConstructiveScores, doc.ConstructiveScores) ||
		got.ConstructiveModelID != doc.ConstructiveModelID || got.ConstructiveScoredAt != doc.ConstructiveScoredAt {
		t.Errorf("constructive fields changed in round trip: %+v", got)
	}
}

func TestLegacyPostScoreFieldsRemainOptional(t *testing.T) {
	for _, body := range []string{
		`{}`,
		`{"combined_perspective_score":0,"perspective_scored_at":"2026-12-22T00:00:00Z"}`,
	} {
		var doc PostDoc
		if err := json.Unmarshal([]byte(body), &doc); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		var source map[string]json.RawMessage
		if err := json.Unmarshal(encoded, &source); err != nil {
			t.Fatal(err)
		}
		for _, field := range []string{
			"combined_perspective_score_metadata", "constructive_scores", "constructive_model_id", "constructive_scored_at",
		} {
			if _, ok := source[field]; ok {
				t.Errorf("legacy document %s gained %s", body, field)
			}
		}
	}
}
