# Ingest Service

Go-based data ingestion services that process BlueSky content from various sources and index them in Elasticsearch for the Green Earth Ingex system.

## Overview

The ingest service suite provides multiple commands for ingesting BlueSky data from different sources:

- **[megastream_ingest](cmd/megastream_ingest/README.md)** - Processes BlueSky posts from Megastream SQLite databases (with embeddings)
- **[jetstream_ingest](cmd/jetstream_ingest/README.md)** - Real-time ingestion of BlueSky "Likes" from the Jetstream WebSocket API

Each command is optimized for its specific data source and use case.

## Features

- **Multiple Data Sources**: Support for Megastream SQLite databases, Jetstream WebSocket API, and more
- **Embedding Support**: Processes pre-computed MiniLM sentence embeddings (megastream_ingest)
- **Real-time Streaming**: WebSocket-based ingestion for live data (jetstream_ingest)
- **Elasticsearch Integration**: Uses [go-elasticsearch](https://pkg.go.dev/github.com/elastic/go-elasticsearch/v9) for data indexing
- **Bulk Indexing**: Efficient batch processing for high-throughput ingestion
- **Graceful Shutdown**: Proper SIGTERM handling and context cancellation
- **Structured Logging**: Configurable logging with multiple levels

## Architecture

```text
Megastream SQLite (S3)   → megastream_ingest → Elasticsearch: posts, replies, tombstones, inferences, hashtags
Jetstream WebSocket      → jetstream_ingest  → Elasticsearch: likes, like tombstones, like counts, quality corpus
                                             → Firestore: follow changes, stale like histories
Elasticsearch            → extract           → Parquet files in GCS
Elasticsearch (hashtags) → elasticsearch_expiry
```

### Project Structure

```text
ingest/
├── cmd/                            # One directory per command
│   ├── megastream_ingest/          # Service: posts from Megastream SQLite files
│   ├── jetstream_ingest/           # Service: likes and follows from the Jetstream WebSocket
│   ├── extract/                    # Job: Elasticsearch to Parquet. Must stay a single main.go
│   ├── elasticsearch_expiry/       # Job: deletes old hashtags. Must stay a single main.go
│   ├── backfill_did/               # One-off: score posts that have no DiD result
│   ├── backfill_perspective/       # One-off: score posts that have no Perspective result
│   └── backfill_quality_index/     # One-off: seed the quality corpus from posts
├── internal/
│   ├── common/                     # Shared by all commands
│   │   ├── config.go               # Environment-based configuration
│   │   ├── elasticsearch_*.go      # ES client, document types, bulk writes, searches, index naming
│   │   ├── megastream_message.go   # Megastream message parsing
│   │   ├── jetstream_message.go    # Jetstream message parsing
│   │   ├── parquet.go              # Parquet schemas
│   │   ├── state.go                # Cursor state, in a local file or GCS
│   │   ├── health.go               # Health endpoint
│   │   └── logger.go, otel_metrics.go
│   ├── megastream_ingest/          # Local and S3 file discovery and reading
│   ├── jetstream_ingest/           # WebSocket client, lease, rate limiter, Firestore writers
│   ├── elasticsearch_expiry/       # Expiry logic
│   ├── inference/                  # Post-tower embeddings from inference-service
│   ├── did/                        # Dignity in Difference scoring
│   ├── perspective/                # Perspective scoring
│   ├── language/                   # Language detection
│   └── embeddings/                 # Embedding encoding for Parquet
├── scripts/
│   ├── deploy.sh                                      # Deployment automation
│   ├── rollback.sh                                    # Roll back services and jobs
│   ├── jetstream_health.py                            # Post-deploy health check for jetstream-ingest
│   ├── gcp_setup.sh                                   # GCP environment setup
│   ├── ingestctl.sh                                   # Control script for ingest services
│   ├── backfill_extract.sh                            # Re-run the extract job over a past time range
│   ├── k8s_recreate_api_keys.sh                       # Recreate the Elasticsearch API keys
│   ├── k8s_check_disk_usage.sh                        # Elasticsearch disk usage
│   ├── k8s_delete_es_data_via_api.sh                  # Delete ES data via API (safe)
│   ├── k8s_delete_es_data_filesystem_emergency.sh     # Delete ES data from filesystem (emergency only)
│   ├── fix_es_readonly.sh                             # Fix ES read-only blocks
│   ├── es_stats.py                                    # Ingest-rate and video-size stats from ES
│   ├── megastream_drop_analysis.py                    # What share of ingested posts we could skip
│   ├── megastream_label_inventory.py                  # Moderation labels present in megastream data
│   ├── megastream_labeler_coverage.py                 # What a third-party labeler would catch
│   ├── enumerate_labeler.py                           # Build/refresh a labeler's account DID set
│   ├── jetstream_like_sample.py                       # Flagged share of live like traffic
│   └── fetch_modlist.py                               # Download a moderation list via getRepo
├── go.mod                          # Module: github.com/greenearth/ingest
└── test_data/                      # Sample SQLite databases for testing
```

### Core Components

**Shared Components** (`internal/common/`):

- **Message Parsers**: Transform raw data to structured messages (MegaStream, Jetstream)
- **Elasticsearch Client**: Handles indexing with bulk operations for all document types
- **State Manager**: Saves the cursor each service resumes from
- **Configuration**: Environment-based config with validation
- **Logger**: Structured logging with configurable output

**Command-Specific Components**:

- **Spooler** (`internal/megastream_ingest/`): Discovers and processes SQLite files from local filesystem or S3
- **WebSocket Client** (`internal/jetstream_ingest/`): Connects to Jetstream and processes real-time events

## Local Development

### Prerequisites

- Go 1.27 (see `go.mod`)
- Access to Elasticsearch cluster (see [../index/README.md](../index/README.md) for local setup)

### Quick Start

```bash
# Install dependencies
go mod download

# Run tests for common libraries
go test ./internal/common -v

# Build megastream_ingest
go build -o megastream_ingest ./cmd/megastream_ingest

# Build jetstream_ingest
go build -o jetstream_ingest ./cmd/jetstream_ingest

# Or run directly without building
go run ./cmd/megastream_ingest --source local --mode once
go run ./cmd/jetstream_ingest --dry-run
```

See individual command READMEs for detailed usage:

- [megastream_ingest documentation](cmd/megastream_ingest/README.md)
- [jetstream_ingest documentation](cmd/jetstream_ingest/README.md)
- [extract documentation](cmd/extract/README.md)
- [elasticsearch_expiry documentation](cmd/elasticsearch_expiry/README.md)

The labeler and megastream analysis scripts under `scripts/` are reference
implementations for
[#474](https://github.com/greenearth-social/ingex/issues/474) — filtering
inauthentic accounts out of ingest.

## Configuration

Each command has its own configuration requirements. See the individual command READMEs for details:

- [megastream_ingest configuration](cmd/megastream_ingest/README.md#configuration)
- [jetstream_ingest configuration](cmd/jetstream_ingest/README.md#configuration)

### Common Configuration

**All commands require:**

- `GE_ELASTICSEARCH_URL` - Elasticsearch cluster endpoint
- `GE_ELASTICSEARCH_API_KEY` - Elasticsearch API key with appropriate index permissions
- `GE_LOGGING_ENABLED` - Enable/disable logging (default: `true`)

### Getting an Elasticsearch API Key

For local development with Kibana:

1. Access Kibana at <https://localhost:5601> (via port-forward)
2. Navigate to **Stack Management → Security → API Keys**
3. Click **Create API key**
4. Configure with appropriate index permissions (see command-specific docs)
5. Copy the encoded API key

Or via command line:

```bash
# Port-forward to Elasticsearch
kubectl port-forward service/greenearth-es-http 9200 -n greenearth-local

# Get elastic password
ELASTIC_PASSWORD=$(kubectl get secret greenearth-es-elastic-user -n greenearth-local -o go-template='{{.data.elastic | base64decode}}')

# Create API key
# Two index entries are required: one for the ILM-managed backing indices (hyphenated,
# e.g. post-tombstones-2026-06-03-23-30) and one for the alias names (underscored,
# e.g. post_tombstones). EnsureIndex calls both indices.create and indices.updateAliases,
# and ES evaluates permissions against whichever name appears in each request.
curl -k -X POST "https://localhost:9200/_security/api_key" \
  -u "elastic:$ELASTIC_PASSWORD" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "ingest-service-key",
    "role_descriptors": {
      "ingest_role": {
        "cluster": ["manage_index_templates", "monitor"],
        "indices": [
          {
            "names": [
              "posts-*", "post-tombstones-*",
              "replies-*", "reply-tombstones-*",
              "likes-*", "like-tombstones-*",
              "inferences-*", "hashtags_v1*"
            ],
            "privileges": ["all"]
          },
          {
            "names": [
              "posts", "post_tombstones",
              "replies", "reply_tombstones",
              "likes", "like_tombstones",
              "inferences", "hashtags"
            ],
            "privileges": ["all"]
          }
        ]
      }
    }
  }'
```

Use the `encoded` value from the response.

**For Local Source (`--source local`):**

- `GE_LOCAL_SQLITE_DB_PATH` - Directory containing `.db.zip` files to process
  (the suffix is required, but the contents may be either a zip archive or a
  raw SQLite database — the spooler sniffs which)

**For S3 Source (`--source s3`):**

- `GE_AWS_S3_BUCKET` - S3 bucket name containing SQLite files (requester-pays)
- `GE_AWS_S3_PREFIX` - S3 key prefix (folder path)
- `GE_AWS_REGION` - AWS region (default: "us-east-1")

**Optional:**

- `GE_LOGGING_ENABLED` - Enable/disable logging (default: true)
- `GE_SPOOL_INTERVAL_SEC` - Polling interval in seconds for spool mode (default: 60)
- `GE_MEGASTREAM_STATE_FILE` - Path to the state file that holds the cursor, local or `gs://` (default: ".megastream_state.json")

### Local Testing

**Local Source:**

```bash
export GE_LOCAL_SQLITE_DB_PATH="/path/to/megastream/"
export GE_ELASTICSEARCH_URL="https://localhost:9200"
export GE_ELASTICSEARCH_API_KEY="asdvnasdfdsa=="
export GE_LOGGING_ENABLED="true"

./megastream_ingest --source local --mode once --skip-tls-verify
```

**S3 Source:**

```bash
export GE_AWS_S3_BUCKET="my-bucket"
export GE_AWS_S3_PREFIX="megastream/databases/"
export GE_AWS_REGION="us-west-2"
export GE_ELASTICSEARCH_URL="https://localhost:9200"
export GE_ELASTICSEARCH_API_KEY="asdvnasdfdsa=="

./megastream_ingest --source s3 --mode spool --skip-tls-verify --no-rewind
```

## Deployment

See `./scripts/gcp_setup.sh` and `./scripts/deploy.sh`.

The extract and expiry jobs are built from a copy of `go.mod`, `internal/` and their
`main.go` alone. A second file in either command would pass CI and break the deploy.

### Git sha traceability

So the stamped sha always matches what ships, `deploy.sh` **refuses to deploy
with a dirty working tree** (uncommitted changes). Deploying an unpushed branch
is fine — only a dirty tree is rejected. Commit or stash first.

It then stamps the short git sha of the deployed code (`GIT_SHA`) onto every
service and job in two places:

- **Env var `GE_GIT_SHA`** — each binary reports it on its health endpoint (see
  below) and prefixes it onto every log line.
- **Cloud Run label `git-sha=<sha>`** — tags the service/revision (and job) so
  past deployments are identifiable when choosing a rollback target
  (`./scripts/rollback.sh --list`, see [Rolling back a
  deployment](#rolling-back-a-deployment)).

### Verifying a jetstream deploy

`scripts/jetstream_health.py` checks the revision currently serving
`jetstream-ingest` against the window just before it went live, and exits `0`
(healthy), `1` (unhealthy, with reasons) or `2` (too early to tell). Run it
about three minutes after `deploy.sh jetstream` returns, and before promoting
the same commit from stage to prod:

```bash
./scripts/deploy.sh jetstream --environment stage
# ~3 minutes later:
./scripts/jetstream_health.py --environment stage && \
  ./scripts/deploy.sh jetstream --environment prod
# ~3 minutes later:
./scripts/jetstream_health.py --environment prod
```

It checks that the revision is Ready at 100% traffic, that inbound event volume
has not collapsed against the baseline, that the cursor is persisting, and that
the serving revision has no crash/restart logs and has stopped logging errors.
A few `[ERROR]` lines at the cutover — typically an ES `409
version_conflict_engine_exception` on a like-count update while the old and new
revisions overlap — are normal and do not fail it. `--minutes N` drops the
before/after comparison for a plain health read; `--since` sets the cutover
time explicitly. See the script's docstring for the exact thresholds.

### Rolling back a deployment

`deploy.sh` builds from source, so the repo never names an image tag and there
is nothing to rebuild from an old sha: the deployed artifacts themselves are the
rollback targets. `scripts/rollback.sh` uses the same workload names as
`deploy.sh` and rolls back all four by default.

```bash
./scripts/rollback.sh --environment prod --list   # candidates for all workloads
./scripts/rollback.sh --environment prod          # everything back one deployment
./scripts/rollback.sh jetstream --environment prod        # one workload
./scripts/rollback.sh --environment prod --to e11d1b2     # a specific git sha
```

`--dry-run` prints the exact `gcloud` commands without running them; `--yes`
skips the confirmation prompt. The script resolves the whole plan first and
shows it before changing anything, so a rollback across four workloads is one
decision rather than four.

The two workload kinds roll back differently:

| | Mechanism | History | Window |
| --- | --- | --- | --- |
| **Services** (`jetstream-ingest`, `megastream-ingest`) | Shift 100% of traffic to an older revision, which pins the image digest and env config it was deployed with | Cloud Run revisions | The 10 most recent revisions — `deploy.sh` deletes the rest on each deploy |
| **Jobs** (`elasticsearch-expiry`, `extract`) | Re-point the job's template at an earlier image | Job **executions**, each of which snapshots the image digest and `GE_GIT_SHA` it ran with | Bounded by execution history (`--max-executions`, default 1000 ≈ three weeks) |

Cloud Run jobs have no revisions — a job is a single mutable template — which is
why their history comes from executions instead. Both jobs run on a schedule, so
every deployed generation that survived one tick is recoverable, and Artifact
Registry keeps the old digests. Rolling a job back changes its **image only**;
other env vars keep their current values. The rolled-back image takes effect on
the job's next scheduled run, or immediately via `gcloud run jobs execute`.

After a service rollback the script polls `/health` until the service reports
the target's sha, so the rollback is confirmed from outside Cloud Run's own
bookkeeping.

**Getting back out:** a service rollback pins traffic to a named revision,
taking `LATEST` out of the traffic split. `deploy.sh` resets traffic to `LATEST`
after a successful deploy, so deploying the fix is all it takes; for jobs, the
next deploy replaces the template outright. Because the reset runs only on
success, a failed build leaves traffic on the rolled-back revision.

**When to rebuild from git instead.** Every ingest workload reaches Elasticsearch
at an internal LB IP baked in at deploy time. If that IP has moved since the
target was deployed, rolling back restores a dead address — `rollback.sh` warns
about this when it can reach the cluster, and it is also the fallback when the
target has aged out of the window:

```bash
git checkout <sha> && ./scripts/deploy.sh --environment prod
```

Elasticsearch itself rolls back separately; see the
[index README](../index/README.md).

Rollbacks are manual by design. Cloud Run's own health-check behavior is
untouched — a revision that never becomes Ready never receives traffic.

### Health endpoint

Every service and job runs a small health server (`internal/common/health.go`)
on port 8080 (falling back up to 8089). It serves `/health`, `/healthz`,
`/ready`, and `/`. The JSON payload includes the deployed sha, so you can confirm
which revision is live and pin it in bug reports:

```json
{"healthy": true, "status": "healthy", "started_at": "…", "git_sha": "e9f07f5"}
```

`git_sha` is omitted when running unstamped code (e.g. local dev, where
`GE_GIT_SHA` is unset).

## Development

### Code Organization

- **`cmd/`**: Executable entry points (one per command/service)
- **`internal/common/`**: Shared libraries usable across multiple services
- **`internal/<service>/`**: Service-specific implementations
- **Test files**: Co-located with source files (`*_test.go`)

### Import Paths

All internal imports use the full module path from `go.mod`:

```go
import (
    "github.com/greenearth/ingest/internal/common"
    "github.com/greenearth/ingest/internal/megastream_ingest"
    "github.com/greenearth/ingest/internal/jetstream_ingest"
)
```

### Testing and Linting

Install golangci-lint:

```bash
# macOS
brew install golangci-lint

# Linux
curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/master/install.sh | sh -s -- -b $(go env GOPATH)/bin

# Or using go install (slower, not recommended by package authors)
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest
```

Run locally:

```bash
cd ingest

# Run all tests with race detector
go test -v -race ./...

# Run linter
golangci-lint run

# Run tests with coverage
go test -v -coverprofile=coverage.out ./...
go tool cover -html=coverage.out
```

**VS Code Setup**: Open the VScode settings, find the golang linter, and select `golangci-lint-v2` from the dropdown.

This enables real-time linting in the editor using the project's `.golangci.yml` configuration.

### CI

The project uses GitHub Actions for continuous integration:

- **Tests**: `go vet` and `go test -race`
- **Linting**: golangci-lint with static analysis
- **Build**: `jetstream_ingest` and `megastream_ingest`

It runs only when something under `ingest/` changes. One test here also checks the
index templates in `../index`, so run the tests yourself after changing only those
([#593](https://github.com/greenearth-social/ingex/issues/593)).

See `.github/workflows/go-ci.yml` for CI configuration.

### Integration Testing

See individual command READMEs for command-specific integration testing:

- [megastream_ingest testing](cmd/megastream_ingest/README.md#testing)
- [jetstream_ingest testing](cmd/jetstream_ingest/README.md#building)

## Elasticsearch Indexes

Commands read and write through aliases (`posts`, `likes`, ...). Behind each is one
index per period, such as `posts-2026-w15`: weekly in prod, hourly in stage, every ten
minutes locally (`GE_INDEX_PERIOD`). The services create each new index and make it the
alias's write index (`EnsureIndex`), and ILM deletes the old ones. That matters when
using an alias:

- A search covers every index behind it.
- A write reaches only the write index. An update or delete of a document in an older
  index returns 404 ([#586](https://github.com/greenearth-social/ingex/issues/586)).
  `backfill_did` and `backfill_perspective` avoid this by writing to the index each
  document was found in.
- A multi-get fails once there is more than one index
  ([#587](https://github.com/greenearth-social/ingex/issues/587)).

`hashtags` and `inferences` work differently: `hashtags` is a single index
(`hashtags_v1`), and ILM rolls `inferences` over.

The main document types are below. Their fields are defined in
`internal/common/elasticsearch_docs.go`, and their mappings in
`../index/deploy/k8s/base/templates/`.

### Posts (`posts` alias)

BlueSky posts with full content and embeddings (from megastream_ingest):

- `at_uri` - AT Protocol URI
- `author_did` - Author's DID
- `content` - Post text
- `created_at` - Creation timestamp
- `quote_post` - URI of the quoted post
- `embeddings` - Content embeddings from Megastream and the post tower's embedding
- `like_count` - Kept up to date by jetstream_ingest
- `indexed_at` - Indexing timestamp

Replies go to the `replies` alias instead, with `thread_root_post` and
`thread_parent_post`. They have no post-tower embedding or scores.

### Post Tombstones (`post_tombstones` alias)

Deleted post records, also written to `reply_tombstones` (from megastream_ingest):

- `at_uri` - AT Protocol URI of deleted post
- `author_did` - Author's DID
- `deleted_at` - Deletion timestamp
- `indexed_at` - Indexing timestamp

### Likes (`likes` alias)

BlueSky like events (from jetstream_ingest):

- `at_uri` - AT Protocol URI of the like
- `subject_uri` - URI of the post being liked
- `author_did` - DID of user who liked
- `created_at` - Like creation timestamp
- `indexed_at` - Indexing timestamp

Removed likes are recorded in `like_tombstones`.

See [../index/README.md](../index/README.md) for Elasticsearch infrastructure setup and index template details.
