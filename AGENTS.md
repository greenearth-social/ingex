# AGENTS.md: `ingex`

Go services that copy Bluesky posts and likes into Elasticsearch, where the `api` repo searches
them to build feeds. Data flow:

- **megastream_ingest** (service): reads SQLite files of enriched posts from S3. Adds a post-tower
  embedding (inference-service) and scores (DiD, Perspective), then writes `posts`, `replies`,
  tombstones, `inferences` and `hashtags`.
- **jetstream_ingest** (service): follows likes and follows on the Jetstream WebSocket. Writes `likes`,
  keeps `like_count` on posts, copies posts with enough likes to `posts-quality-*`, and updates the
  api's per-user caches in Firestore.
- **extract** (job): Elasticsearch to Parquet in GCS. **elasticsearch_expiry** (job): deletes old hashtags.

## Where things live

- `ingest/cmd/<command>/`: entry points, each with its own files. `backfill_*` are run by hand.
- `ingest/internal/common/`: config, document types, Elasticsearch reads and writes
  (`elasticsearch_*.go`), message parsing, saved cursor (`state.go`), logs and metrics.
- `ingest/internal/<name>/`: code for one command (`jetstream_ingest`, ...) or one scorer (`did`, `perspective`).
- `ingest/scripts/`: deploy, rollback, API keys, health check.
- `index/`: the Elasticsearch cluster. Templates: `index/deploy/k8s/base/templates/`.
- `tools/reindex.py`: reindex CLI, for mapping changes.

## Commands

```bash
cd ingest && go vet ./... && go test -race ./... && golangci-lint run
cd tools && pipenv run pytest      # CI does not run these
devctl test ingex                  # the Go tests in the dev environment; see the internal-tools repo
```

CI runs only when `ingest/` changes ([#593](https://github.com/greenearth-social/ingex/issues/593)). After
changing an index template, run `go test ./internal/common` yourself.

## Couplings that break things

**Elasticsearch**
- An alias such as `posts` covers one index per period. Searches see all of them, bulk writes reach only the
  newest, and a multi-get fails when there are several
  ([#586](https://github.com/greenearth-social/ingex/issues/586),
  [#587](https://github.com/greenearth-social/ingex/issues/587)). To update older documents, write to
  the `_index` a search returned.
- A template applies only to indices created after it. Deploy the template before the code that writes a new
  field, or Elasticsearch guesses its type. The scorers check the mapping first; other writers do not.
- Never exclude `embeddings` from `_source`: partial updates, such as like counts, would delete them. A Go
  test checks this ([#444](https://github.com/greenearth-social/ingex/issues/444)).
- `hashtags` is a single index. Never call `EnsureIndex` on it: that once sent stage's hashtags to a wrong
  index for months (`index/deploy/k8s/base/bootstrap-job.yaml`).
- The dev environment in `internal-tools` loads the same templates, so renaming one affects it.

**Settings shared with others**
- `GE_QUALITY_LIKE_THRESHOLD` decides which posts enter the quality corpus (`posts-quality-*`, read through
  the `posts_recent_quality` alias). Keep `GE_LIKE_COUNT_EXACT_BELOW` at or above it. It is independent of
  the api's `MIN_LIKE_COUNT`.
- `GE_QUALITY_RETENTION_AGE` must match the ILM delete age of `posts-quality-*`.
- The DiD and Perspective rate limits are shared by prod, stage, the api and backfills. The split is in the
  comments in `ingest/internal/common/config.go`. Raising one share takes from the others.
- The api's Elasticsearch key is read-only; the commands here use another. `ingest/scripts/k8s_recreate_api_keys.sh`
  makes both, and prints them.

**Running and deploying**
- Every command needs `GE_ELASTICSEARCH_URL` and, except in most dry runs, `GE_ELASTICSEARCH_API_KEY`.
- `megastream_ingest --source local` deletes each file it has read, even with `--dry-run`. Use a copy of `ingest/test_data`.
- `cmd/extract` and `cmd/elasticsearch_expiry` must each stay a single `main.go`: `deploy.sh` copies nothing
  else, and CI does not run that build.
- `deploy.sh` refuses a dirty tree, and stamps the commit on what it deploys.
- Jetstream has 10 seconds to stop on Cloud Run: 5 to drain, the rest to release its GCS lease and send metrics.
  Work added to shutdown must fit.
- After `ingest/scripts/deploy.sh jetstream --environment <env>`, wait about 3 minutes and run
  `ingest/scripts/jetstream_health.py --environment <env>` before going on. Exit 0 is healthy, 1 unhealthy,
  2 too early.
- Errors are logged as plain text (`[ERROR] ...`), so a `severity>=ERROR` log filter misses them.

## More

- [ingest/README.md](ingest/README.md): running, deploying, tracing a deploy, indexes. Each service and job has its own README.
- [index/README.md](index/README.md): cluster deploys, schema changes, snapshots and restore.
- [README.md](README.md): reindexing, the public dataset.
