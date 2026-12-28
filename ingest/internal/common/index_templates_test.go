package common

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// templatesDir locates index/deploy/k8s/base/templates relative to this package.
//
// Caveat: these YAML files are outside this Go package, so `go test` will serve
// a cached PASS after they change. Run with `-count=1` when editing a template.
// CI starts from a cold cache, so the guard is reliable there.
func templatesDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join("..", "..", "..", "index", "deploy", "k8s", "base", "templates")
	if _, err := os.Stat(dir); err != nil {
		t.Skipf("index templates not found at %s: %v", dir, err)
	}
	return dir
}

var templateVarRE = regexp.MustCompile(`\$\([A-Z_]+\)`)

// loadTemplateJSON extracts the template JSON from a k8s ConfigMap YAML,
// substituting kustomize vars with a placeholder so it parses. The YAML here is
// a fixed two-level shape, so a full YAML parser is not needed.
func loadTemplateJSON(t *testing.T, path string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}

	lines := strings.Split(string(raw), "\n")
	start := -1
	for i, line := range lines {
		if strings.HasSuffix(strings.TrimSpace(line), ".json: |") {
			start = i + 1
			break
		}
	}
	if start < 0 {
		t.Fatalf("%s: no '<name>.json: |' block found", filepath.Base(path))
	}

	var body []string
	for _, line := range lines[start:] {
		if strings.TrimSpace(line) == "" {
			body = append(body, "")
			continue
		}
		if !strings.HasPrefix(line, "    ") {
			break
		}
		body = append(body, strings.TrimPrefix(line, "    "))
	}

	cleaned := templateVarRE.ReplaceAllString(strings.Join(body, "\n"), "1")
	var doc map[string]any
	if err := json.Unmarshal([]byte(cleaned), &doc); err != nil {
		t.Fatalf("%s: parse template JSON: %v", filepath.Base(path), err)
	}
	return doc
}

// TestIndexTemplatesDoNotExcludeEmbeddingsFromSource guards greenearth-social/ingex#444.
//
// Elasticsearch's update API rebuilds a document from its stored _source, so any
// field excluded from _source is silently dropped the next time the document is
// updated. Both like-count write paths (BulkUpdateLikeCounts here, and the
// devenv seed) are exactly such updates, so excluding "embeddings" from _source
// meant a post lost every embedding the first time it was liked — which made
// `like_count>=20` and "has a searchable vector" mutually exclusive and left
// two-tower kNN unable to return anything.
//
// "mode": "synthetic" is NOT the fix: it is an Enterprise feature, and on our
// basic licence Elasticsearch silently ignores it and stores _source normally.
// Measured on ES 9.0.0: a synthetic-mode index and a default index produced
// byte-identical stores, and the synthetic index's mapping did not echo the
// _source block back at all. Anything that relies on it would be a no-op that
// reads as a working optimisation, so this test rejects it too.
func TestIndexTemplatesDoNotExcludeEmbeddingsFromSource(t *testing.T) {
	dir := templatesDir(t)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read templates dir: %v", err)
	}

	checked := 0
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), "-index-template.yaml") {
			continue
		}
		doc := loadTemplateJSON(t, filepath.Join(dir, entry.Name()))

		tmpl, ok := doc["template"].(map[string]any)
		if !ok {
			continue
		}
		mappings, ok := tmpl["mappings"].(map[string]any)
		if !ok {
			continue
		}
		checked++

		source, ok := mappings["_source"].(map[string]any)
		if !ok {
			continue
		}

		if mode, _ := source["mode"].(string); mode == "synthetic" {
			t.Errorf("%s sets _source.mode=synthetic: that is an Enterprise feature, "+
				"silently ignored on our basic licence (measured byte-identical to a "+
				"default index on ES 9.0.0). It looks like an optimisation but is a "+
				"no-op — see ingex#444", entry.Name())
		}

		excludes, ok := source["excludes"].([]any)
		if !ok {
			continue
		}
		for _, ex := range excludes {
			field, _ := ex.(string)
			if field == "embeddings" || strings.HasPrefix(field, "embeddings.") {
				t.Errorf("%s excludes %q from _source: any update to a document "+
					"(e.g. a like_count increment) will silently drop it, destroying "+
					"the vectors two-tower kNN and the extract/training pipeline rely "+
					"on — see ingex#444", entry.Name(), field)
			}
		}
	}

	if checked == 0 {
		t.Fatal("no index templates were parsed; the check did not run")
	}
}

func TestPostIndexTemplateStoresTopicScoresWithoutMappingLabels(t *testing.T) {
	dir := templatesDir(t)
	doc := loadTemplateJSON(t, filepath.Join(dir, "posts-ilm-index-template.yaml"))
	tmpl, ok := doc["template"].(map[string]any)
	if !ok {
		t.Fatal("template object is missing")
	}
	mappings, ok := tmpl["mappings"].(map[string]any)
	if !ok {
		t.Fatal("template.mappings object is missing")
	}
	properties, ok := mappings["properties"].(map[string]any)
	if !ok {
		t.Fatal("template.mappings.properties object is missing")
	}
	field, ok := properties["topic_scores"].(map[string]any)
	if !ok {
		t.Fatal("topic_scores mapping is missing")
	}

	if got := field["type"]; got != "object" {
		t.Errorf("type = %v, want object", got)
	}
	if got := field["enabled"]; got != false {
		t.Errorf("enabled = %v, want false", got)
	}
	if _, ok := field["properties"]; ok {
		t.Error("topic labels must not be mapped as properties")
	}
}

func TestQualityPostIndexTemplateDoesNotStoreTopicScores(t *testing.T) {
	dir := templatesDir(t)
	doc := loadTemplateJSON(t, filepath.Join(dir, "posts-quality-ilm-index-template.yaml"))
	tmpl, ok := doc["template"].(map[string]any)
	if !ok {
		t.Fatal("template object is missing")
	}
	mappings, ok := tmpl["mappings"].(map[string]any)
	if !ok {
		t.Fatal("template.mappings object is missing")
	}
	properties, ok := mappings["properties"].(map[string]any)
	if !ok {
		t.Fatal("template.mappings.properties object is missing")
	}
	if _, ok := properties["topic_scores"]; ok {
		t.Error("topic_scores belongs only in the canonical posts index")
	}
}

func TestPostIndexTemplatesSupportConstructiveScoreProvenance(t *testing.T) {
	for _, name := range []string{"posts-ilm-index-template.yaml", "posts-quality-ilm-index-template.yaml"} {
		t.Run(name, func(t *testing.T) {
			doc := loadTemplateJSON(t, filepath.Join(templatesDir(t), name))
			tmpl, ok := doc["template"].(map[string]any)
			if !ok {
				t.Fatal("template object is missing")
			}
			mappings, ok := tmpl["mappings"].(map[string]any)
			if !ok {
				t.Fatal("template.mappings object is missing")
			}
			properties, ok := mappings["properties"].(map[string]any)
			if !ok {
				t.Fatal("template.mappings.properties object is missing")
			}

			// Ranking keeps using the indexed scalar; provenance is additive.
			wantScore := map[string]any{"type": "float", "index": true}
			if !reflect.DeepEqual(properties["combined_perspective_score"], wantScore) {
				t.Errorf("combined_perspective_score = %v, want %v", properties["combined_perspective_score"], wantScore)
			}
			wantMetadata := map[string]any{
				"type":    "object",
				"dynamic": false,
				"properties": map[string]any{
					"model_id":      map[string]any{"type": "keyword", "index": true},
					"data_complete": map[string]any{"type": "boolean", "index": true},
				},
			}
			if !reflect.DeepEqual(properties["combined_perspective_score_metadata"], wantMetadata) {
				t.Errorf("combined_perspective_score_metadata = %v, want %v", properties["combined_perspective_score_metadata"], wantMetadata)
			}
			wantLanguage := map[string]any{"type": "keyword", "index": true}
			if !reflect.DeepEqual(properties["language"], wantLanguage) {
				t.Errorf("language = %v, want %v", properties["language"], wantLanguage)
			}

			if name == "posts-quality-ilm-index-template.yaml" {
				for _, field := range []string{"perspective_scores", "constructive_scores", "constructive_model_id", "constructive_scored_at"} {
					if _, ok := properties[field]; ok {
						t.Errorf("%s belongs only in the canonical posts index", field)
					}
				}
				return
			}

			perspective, ok := properties["perspective_scores"].(map[string]any)
			if !ok {
				t.Fatal("perspective_scores mapping is missing")
			}
			if !reflect.DeepEqual(properties["constructive_scores"], perspective) {
				t.Errorf("constructive_scores = %v, want the same attribute mapping as perspective_scores", properties["constructive_scores"])
			}
			wantModel := map[string]any{"type": "keyword", "index": true}
			if !reflect.DeepEqual(properties["constructive_model_id"], wantModel) {
				t.Errorf("constructive_model_id = %v, want %v", properties["constructive_model_id"], wantModel)
			}
			wantTimestamp := map[string]any{"type": "date", "format": "iso8601", "index": true}
			if !reflect.DeepEqual(properties["constructive_scored_at"], wantTimestamp) {
				t.Errorf("constructive_scored_at = %v, want %v", properties["constructive_scored_at"], wantTimestamp)
			}
		})
	}
}
