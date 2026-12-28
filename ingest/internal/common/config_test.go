package common

import (
	"os"
	"testing"
	"time"
)

func TestLoadConfig_Defaults(t *testing.T) {
	// Clear any existing environment variables
	clearEnvVars()

	config := LoadConfig()

	if config.WebSocketWorkers != 3 {
		t.Errorf("Expected default WebSocketWorkers to be 3, got %d", config.WebSocketWorkers)
	}

	if config.ElasticsearchWorkers != 5 {
		t.Errorf("Expected default ElasticsearchWorkers to be 5, got %d", config.ElasticsearchWorkers)
	}

	if config.WorkerTimeout != 30*time.Second {
		t.Errorf("Expected default WorkerTimeout to be 30s, got %v", config.WorkerTimeout)
	}

	if !config.LoggingEnabled {
		t.Error("Expected default LoggingEnabled to be true")
	}

	if config.QualityLikeThreshold != 10 {
		t.Errorf("Expected default QualityLikeThreshold to be 10, got %d", config.QualityLikeThreshold)
	}
}

func TestLoadConfig_FromEnvironment(t *testing.T) {
	// Set environment variables
	setEnvForTest(t, "GE_ELASTICSEARCH_URL", "http://test.example.com:9200")
	setEnvForTest(t, "GE_WEBSOCKET_WORKERS", "10")
	setEnvForTest(t, "GE_ELASTICSEARCH_WORKERS", "15")
	setEnvForTest(t, "GE_WORKER_TIMEOUT", "45s")
	setEnvForTest(t, "GE_LOGGING_ENABLED", "false")
	setEnvForTest(t, "PORT", "3000")

	defer clearEnvVars()

	config := LoadConfig()

	if config.ElasticsearchURL != "http://test.example.com:9200" {
		t.Errorf("Expected ElasticsearchURL from env, got %s", config.ElasticsearchURL)
	}

	if config.WebSocketWorkers != 10 {
		t.Errorf("Expected WebSocketWorkers from env to be 10, got %d", config.WebSocketWorkers)
	}

	if config.ElasticsearchWorkers != 15 {
		t.Errorf("Expected ElasticsearchWorkers from env to be 15, got %d", config.ElasticsearchWorkers)
	}

	if config.WorkerTimeout != 45*time.Second {
		t.Errorf("Expected WorkerTimeout from env to be 45s, got %v", config.WorkerTimeout)
	}

	if config.LoggingEnabled {
		t.Error("Expected LoggingEnabled from env to be false")
	}
}

func TestLoadConfig_InvalidValues(t *testing.T) {
	// Set invalid environment variables that should fall back to defaults
	setEnvForTest(t, "GE_WEBSOCKET_WORKERS", "invalid")
	setEnvForTest(t, "GE_ELASTICSEARCH_WORKERS", "invalid")
	setEnvForTest(t, "GE_WORKER_TIMEOUT", "invalid")
	setEnvForTest(t, "GE_LOGGING_ENABLED", "invalid")

	defer clearEnvVars()

	config := LoadConfig()

	// Should fall back to defaults for invalid values
	if config.WebSocketWorkers != 3 {
		t.Errorf("Expected default WebSocketWorkers for invalid value, got %d", config.WebSocketWorkers)
	}

	if config.ElasticsearchWorkers != 5 {
		t.Errorf("Expected default ElasticsearchWorkers for invalid value, got %d", config.ElasticsearchWorkers)
	}

	if config.WorkerTimeout != 30*time.Second {
		t.Errorf("Expected default WorkerTimeout for invalid value, got %v", config.WorkerTimeout)
	}

	if !config.LoggingEnabled {
		t.Error("Expected default LoggingEnabled for invalid value")
	}
}

func TestLoadConfig_MetricExportIntervalSec_Default(t *testing.T) {
	clearEnvVars()
	config := LoadConfig()

	if config.MetricExportIntervalSec != 60 {
		t.Errorf("Expected default MetricExportIntervalSec 60, got %d", config.MetricExportIntervalSec)
	}
}

func TestLoadConfig_MetricExportIntervalSec_EnvOverride(t *testing.T) {
	clearEnvVars()
	setEnvForTest(t, "GE_METRIC_EXPORT_INTERVAL_SEC", "30")
	defer clearEnvVars()

	config := LoadConfig()

	if config.MetricExportIntervalSec != 30 {
		t.Errorf("Expected MetricExportIntervalSec 30, got %d", config.MetricExportIntervalSec)
	}
}

func TestLoadConfig_GCPFields(t *testing.T) {
	clearEnvVars()

	config := LoadConfig()
	if config.GCPProjectID != "" {
		t.Errorf("Expected default GCPProjectID empty, got %s", config.GCPProjectID)
	}
	if config.GCPRegion != "us-east1" {
		t.Errorf("Expected default GCPRegion us-east1, got %s", config.GCPRegion)
	}
	if config.Environment != "local" {
		t.Errorf("Expected default Environment local, got %s", config.Environment)
	}

	setEnvForTest(t, "GE_GCP_PROJECT_ID", "my-project")
	setEnvForTest(t, "GE_GCP_REGION", "us-west1")
	setEnvForTest(t, "GE_ENVIRONMENT", "prod")
	defer clearEnvVars()

	config = LoadConfig()
	if config.GCPProjectID != "my-project" {
		t.Errorf("Expected GCPProjectID my-project, got %s", config.GCPProjectID)
	}
	if config.GCPRegion != "us-west1" {
		t.Errorf("Expected GCPRegion us-west1, got %s", config.GCPRegion)
	}
	if config.Environment != "prod" {
		t.Errorf("Expected Environment prod, got %s", config.Environment)
	}
}

func clearEnvVars() {
	envVars := []string{
		"GE_ELASTICSEARCH_URL",
		"GE_WEBSOCKET_WORKERS",
		"GE_ELASTICSEARCH_WORKERS",
		"GE_WORKER_TIMEOUT",
		"GE_LOGGING_ENABLED",
		"GE_METRIC_EXPORT_INTERVAL_SEC",
		"GE_GCP_PROJECT_ID",
		"GE_GCP_REGION",
		"GE_ENVIRONMENT",
		"GE_INFERENCE_BASE_URL",
		"GE_INFERENCE_API_KEY",
		"GE_INFERENCE_TIMEOUT",
		"GE_INFERENCE_CHUNK_SIZE",
		"GE_INFERENCE_MAX_CONCURRENCY",
		"GE_INFERENCE_RETRY_MAX",
		"GE_PERSPECTIVE_API_KEY",
		"GE_PERSPECTIVE_HOST",
		"GE_PERSPECTIVE_QPS",
		"GE_PERSPECTIVE_ON_QUOTA",
		"GE_PERSPECTIVE_TIMEOUT",
		"GE_PERSPECTIVE_MAX_CONCURRENCY",
		"GE_PERSPECTIVE_RETRY_MAX",
		"GE_DID_API_KEY",
		"GE_DID_HOST",
		"GE_DID_MODEL",
		"GE_DID_TPS",
		"GE_DID_BURST",
		"GE_DID_BATCH_SIZE",
		"GE_DID_MAX_CONCURRENCY",
		"GE_DID_TIMEOUT",
		"GE_DID_RETRY_MAX",
		"PORT",
	}

	for _, env := range envVars {
		_ = os.Unsetenv(env) // Ignore errors in test cleanup
	}
}

func setEnvForTest(t *testing.T, key, value string) {
	t.Helper()
	if err := os.Setenv(key, value); err != nil {
		t.Fatalf("Failed to set environment variable %s: %v", key, err)
	}
}

func TestLoadConfig_InferenceDefaults(t *testing.T) {
	clearEnvVars()

	config := LoadConfig()

	if config.InferenceBaseURL != "" {
		t.Errorf("Expected default InferenceBaseURL to be empty (disabled), got %s", config.InferenceBaseURL)
	}
	if config.InferenceAPIKey != "" {
		t.Errorf("Expected default InferenceAPIKey to be empty, got %s", config.InferenceAPIKey)
	}
	if config.InferenceTimeout != 10*time.Second {
		t.Errorf("Expected default InferenceTimeout to be 10s, got %v", config.InferenceTimeout)
	}
	if config.InferenceChunkSize != 64 {
		t.Errorf("Expected default InferenceChunkSize to be 64, got %d", config.InferenceChunkSize)
	}
	if config.InferenceMaxConcurrency != 8 {
		t.Errorf("Expected default InferenceMaxConcurrency to be 8, got %d", config.InferenceMaxConcurrency)
	}
	if config.InferenceRetryMax != 3 {
		t.Errorf("Expected default InferenceRetryMax to be 3, got %d", config.InferenceRetryMax)
	}
}

func TestLoadConfig_InferenceFromEnvironment(t *testing.T) {
	setEnvForTest(t, "GE_INFERENCE_BASE_URL", "https://inference-stage.greenearth.social")
	setEnvForTest(t, "GE_INFERENCE_API_KEY", "test-key")
	setEnvForTest(t, "GE_INFERENCE_TIMEOUT", "30s")
	setEnvForTest(t, "GE_INFERENCE_CHUNK_SIZE", "256")
	setEnvForTest(t, "GE_INFERENCE_MAX_CONCURRENCY", "16")
	setEnvForTest(t, "GE_INFERENCE_RETRY_MAX", "5")

	defer clearEnvVars()

	config := LoadConfig()

	if config.InferenceBaseURL != "https://inference-stage.greenearth.social" {
		t.Errorf("Expected InferenceBaseURL from env, got %s", config.InferenceBaseURL)
	}
	if config.InferenceAPIKey != "test-key" {
		t.Errorf("Expected InferenceAPIKey from env, got %s", config.InferenceAPIKey)
	}
	if config.InferenceTimeout != 30*time.Second {
		t.Errorf("Expected InferenceTimeout from env to be 30s, got %v", config.InferenceTimeout)
	}
	if config.InferenceChunkSize != 256 {
		t.Errorf("Expected InferenceChunkSize from env to be 256, got %d", config.InferenceChunkSize)
	}
	if config.InferenceMaxConcurrency != 16 {
		t.Errorf("Expected InferenceMaxConcurrency from env to be 16, got %d", config.InferenceMaxConcurrency)
	}
	if config.InferenceRetryMax != 5 {
		t.Errorf("Expected InferenceRetryMax from env to be 5, got %d", config.InferenceRetryMax)
	}
}

func TestLoadConfig_PerspectiveDefaults(t *testing.T) {
	clearEnvVars()
	defer clearEnvVars()

	config := LoadConfig()

	// No key, no scoring: this is the kill switch, and it must be the default
	// so a service that has not been given a key does not start calling
	// Google.
	if config.PerspectiveAPIKey != "" {
		t.Errorf("Expected empty PerspectiveAPIKey, got %s", config.PerspectiveAPIKey)
	}
	if config.PerspectiveEnabled() {
		t.Error("PerspectiveEnabled() should be false without an API key")
	}
	// Ingest takes a slice of the 36 000 QPM (600 QPS) per-project quota it
	// shares with stage ingest, the api's serving path and offline scoring
	// jobs. 250 QPS plus the 512 burst (perspectiveBurst) is 15 512 QPM; stage
	// takes 1 412 and serving 3 000 (GE_PERSPECTIVE_QPM there), and 300 QPM
	// stays unclaimed as a buffer for limiters that live in different
	// processes, none of which is exact. What is left is for offline jobs.
	//
	// If this number changes, redo the split in config.go — the failure mode
	// is 429s in production, which no repo's tests can see.
	if config.PerspectiveQPS != 250 {
		t.Errorf("Expected PerspectiveQPS default of 250, got %d", config.PerspectiveQPS)
	}
	const (
		quota, burst, stage, serving, buffer = 36000, 512, 1412, 3000, 300
		offlineFloor                         = 15000
	)
	if offline := quota - (config.PerspectiveQPS*60 + burst) - stage - serving - buffer; offline < offlineFloor {
		t.Errorf("ingest's %d QPM leaves %d QPM for offline scoring jobs, want at least %d",
			config.PerspectiveQPS*60+burst, offline, offlineFloor)
	}
	// Throttling ingest is the safe default; skipping loses scores.
	if config.PerspectiveOnQuota != "wait" {
		t.Errorf("Expected PerspectiveOnQuota default of wait, got %s", config.PerspectiveOnQuota)
	}
	if config.PerspectiveTimeout != 2*time.Second {
		t.Errorf("Expected PerspectiveTimeout default of 2s, got %v", config.PerspectiveTimeout)
	}
	if config.PerspectiveMaxConcurrency != 32 {
		t.Errorf("Expected PerspectiveMaxConcurrency default of 32, got %d", config.PerspectiveMaxConcurrency)
	}
	if config.PerspectiveRetryMax != 2 {
		t.Errorf("Expected PerspectiveRetryMax default of 2, got %d", config.PerspectiveRetryMax)
	}
	// Empty means "the real Google host"; the client fills it in. Defaulting
	// it here instead would make the devenv override harder to spot.
	if config.PerspectiveHost != "" {
		t.Errorf("Expected empty PerspectiveHost, got %s", config.PerspectiveHost)
	}
}

func TestLoadConfig_PerspectiveFromEnv(t *testing.T) {
	clearEnvVars()
	defer clearEnvVars()

	setEnvForTest(t, "GE_PERSPECTIVE_API_KEY", "test-key")
	setEnvForTest(t, "GE_PERSPECTIVE_HOST", "http://perspective-stub:8000")
	setEnvForTest(t, "GE_PERSPECTIVE_QPS", "300")
	setEnvForTest(t, "GE_PERSPECTIVE_ON_QUOTA", "skip")
	setEnvForTest(t, "GE_PERSPECTIVE_TIMEOUT", "5s")
	setEnvForTest(t, "GE_PERSPECTIVE_MAX_CONCURRENCY", "64")
	setEnvForTest(t, "GE_PERSPECTIVE_RETRY_MAX", "4")

	config := LoadConfig()

	if !config.PerspectiveEnabled() {
		t.Error("PerspectiveEnabled() should be true with an API key set")
	}
	if config.PerspectiveHost != "http://perspective-stub:8000" {
		t.Errorf("Expected PerspectiveHost from env, got %s", config.PerspectiveHost)
	}
	if config.PerspectiveQPS != 300 {
		t.Errorf("Expected PerspectiveQPS from env to be 300, got %d", config.PerspectiveQPS)
	}
	if config.PerspectiveOnQuota != "skip" {
		t.Errorf("Expected PerspectiveOnQuota from env to be skip, got %s", config.PerspectiveOnQuota)
	}
	if config.PerspectiveTimeout != 5*time.Second {
		t.Errorf("Expected PerspectiveTimeout from env to be 5s, got %v", config.PerspectiveTimeout)
	}
	if config.PerspectiveMaxConcurrency != 64 {
		t.Errorf("Expected PerspectiveMaxConcurrency from env to be 64, got %d", config.PerspectiveMaxConcurrency)
	}
	if config.PerspectiveRetryMax != 4 {
		t.Errorf("Expected PerspectiveRetryMax from env to be 4, got %d", config.PerspectiveRetryMax)
	}
}

func TestLoadConfig_DiDDefaults(t *testing.T) {
	clearEnvVars()
	defer clearEnvVars()

	config := LoadConfig()

	if config.DiDAPIKey != "" {
		t.Errorf("DiDAPIKey = %q, want no default: megastream refuses to start without a real one", config.DiDAPIKey)
	}
	// The account's 200 texts/s are shared by prod ingest, stage ingest (10,
	// scripts/deploy.sh), and the api with backfills (40). Raising one share
	// means lowering another; see the DiD comment in config.go.
	if got := config.DiDTPS + 10 + 40; got != 200 {
		t.Errorf("the shares of DiD's limit add up to %d texts/s, want 200", got)
	}
	// A request can never be admitted if it is larger than the burst.
	if config.DiDChunkSize > config.DiDBurst {
		t.Errorf("batch size %d exceeds the burst %d", config.DiDChunkSize, config.DiDBurst)
	}
}

func TestLoadConfig_DiDFromEnv(t *testing.T) {
	clearEnvVars()
	defer clearEnvVars()

	setEnvForTest(t, "GE_DID_API_KEY", "key")
	setEnvForTest(t, "GE_DID_HOST", "http://perspective-stub:8000")
	setEnvForTest(t, "GE_DID_MODEL", "keepmesane-v2")
	setEnvForTest(t, "GE_DID_TPS", "5")
	setEnvForTest(t, "GE_DID_BURST", "64")
	setEnvForTest(t, "GE_DID_BATCH_SIZE", "16")
	setEnvForTest(t, "GE_DID_MAX_CONCURRENCY", "2")
	setEnvForTest(t, "GE_DID_TIMEOUT", "3s")
	setEnvForTest(t, "GE_DID_RETRY_MAX", "1")

	config := LoadConfig()

	if config.DiDAPIKey != "key" || config.DiDHost != "http://perspective-stub:8000" || config.DiDModel != "keepmesane-v2" {
		t.Errorf("DiD endpoint settings = %q, %q, %q", config.DiDAPIKey, config.DiDHost, config.DiDModel)
	}
	if config.DiDTPS != 5 || config.DiDBurst != 64 || config.DiDChunkSize != 16 || config.DiDMaxConcurrency != 2 {
		t.Errorf("DiD sizing = %d, %d, %d, %d", config.DiDTPS, config.DiDBurst, config.DiDChunkSize, config.DiDMaxConcurrency)
	}
	if config.DiDTimeout != 3*time.Second || config.DiDRetryMax != 1 {
		t.Errorf("DiD timeout %v, retries %d", config.DiDTimeout, config.DiDRetryMax)
	}
}
