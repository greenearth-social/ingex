# Green Earth Ingex

A data ingestion and indexing system for BlueSky content. This project provides real-time streaming or batch processing capabilities to capture, process, and search BlueSky posts and likes in an ElasticSearch backend.

## Contributing

Interested in contributing? We'd love to have you! 

First, please join our discord and introduce yourself: https://discord.com/invite/8bWEyrkrJC. Unless you've joined the discord and engaged with the community there, all issues/PRs will be auto-closed.

## System Architecture

For the network layout, see [network/README.md](network/README.md).

### Data Ingestion

- **Posts**
  - Processed in batch sqlite files from [Graze Megastream](https://graze.leaflet.pub/3m33mkloj222o)
- **Like**
  - Processed in realtime from [Bluesky JetStream](https://docs.bsky.app/blog/jetstream)
- **Runtime**: Deployed on [Cloud Run](https://cloud.google.com/run/docs) — two
  services (jetstream, megastream) and two scheduled jobs (expiry, extract)
- **Client Library**: [go-elasticsearch](https://pkg.go.dev/github.com/elastic/go-elasticsearch/v9) for connecting to ES and data indexing
- **Documentation**: See [ingest/README.md](ingest/README.md) for development and deployment instructions

### Search & Indexing

- **Search Engine**: [Elasticsearch](https://www.elastic.co/docs/solutions/search) for full-text search and analytics
- **Infrastructure**: [Google Kubernetes Engine](https://cloud.google.com/kubernetes-engine/docs) for hosting
- **Documentation**: See [index/README.md](index/README.md) for deployment and testing instructions

## Development & Deployment

### Repository Structure

- `/ingest` - The Go ingestion services and jobs, and the scripts that deploy them.
- `/index` - The Elasticsearch cluster: Kubernetes manifests, index templates, snapshots and restore.
- `/tools` - The reindex CLI (below) and debugging helpers.
- `/network` - VPC setup for the GKE clusters.
- `/training` - A script to manage GPU VMs for model training.

### Continuous Integration (Github Actions)

[Go CI](.github/workflows/go-ci.yml) tests, lints and builds on PRs that change `ingest/`.
A PR that changes only `index/` or `tools/` runs no checks
([#593](https://github.com/greenearth-social/ingex/issues/593)), so run them yourself:
the index templates are checked by `go test ./internal/common` in `ingest/`, and the
reindex CLI by `pipenv run pytest` in `tools/`.

## Index Schema Migrations

When the Elasticsearch index mappings change (e.g. adding or removing fields, changing `index` flags, changing shard counts, or dropping HNSW graphs), existing indices must be reindexed — ILM templates only apply to newly created indices.

Use `tools/reindex.py` to migrate live indices. The script reindexes each source index into a new destination named `<index>-<commit>`, atomically swaps all aliases, and deletes the source. It supports two independent operations that can be run separately or together:

- **`--migrate`** — reindex + alias swap
- **`--force-merge`** — reduce each index to 1 Lucene segment (reduces per-shard term-seek cost ~30×; heavy I/O, run off-peak)

### Setup

```bash
cd tools
pipenv install
```

### Prerequisites

Before running a migration:

1. Deploy the updated ILM index templates (runs automatically via the deploy script's bootstrap job, or manually with `kubectl apply`).
2. Deploy the new ingest service version so new documents are written in the updated format.

### Credentials

Export ES credentials (or set them in your shell environment):

```bash
export GE_ELASTICSEARCH_URL=https://<host>:9200
export GE_ELASTICSEARCH_USERNAME=elastic          # default: elastic
export GE_ELASTICSEARCH_PASSWORD=<elastic-password>
export GE_ELASTICSEARCH_TLS_SKIP_VERIFY=true      # stage only (self-signed cert)
```

The `elastic` superuser has full cluster privileges and can read all aliases, which is required for the active-index safety check.

### Migration workflow

The active write index is skipped by default. The typical workflow for a full migration is two passes:

**Pass 1 — migrate all historical indices** (the active write index is skipped automatically):

```bash
cd tools
pipenv run python reindex.py --migrate --types posts replies --dry-run  # preview
pipenv run python reindex.py --migrate --types posts replies
```

**Pass 2 — after the period rolls over**, the formerly-active index is now historical. Target it by name with `--indices` to complete the migration:

```bash
# Identify the formerly-active index (e.g. posts-2026-w26)
pipenv run python reindex.py --migrate --indices posts-2026-w26 replies-2026-w26
```

`--indices` bypasses the active-index guard entirely, so no confirmation prompt is needed. This is the safe and recommended way to handle the formerly-active index after rollover.

### Force-merge

Force-merging reduces each shard's Lucene segments to 1, which cuts per-shard term-seek overhead ~30× and improves query latency on historical (read-only) indices. Run it off-peak — it is I/O-intensive.

```bash
# Standalone: submit all force-merges async, then poll with progress
pipenv run python reindex.py --force-merge --types posts replies

# Target specific indices by name
pipenv run python reindex.py --force-merge --indices posts-2026-w25-abc1234
```

Combined with `--migrate`, force-merge fires automatically after each alias swap (fire-and-forget — not waited on, runs concurrently with the next index migration):

```bash
pipenv run python reindex.py --migrate --force-merge --types posts replies
```

### `--include-active` (last resort)

`--include-active` reindexes the index currently receiving live writes. **Only use this when all ingest services have been stopped** — documents written after reindexing starts but before the alias swap completes are permanently lost. Prefer the two-pass workflow with `--indices` after rollover instead.

```bash
# Prompts for explicit confirmation before proceeding
pipenv run python reindex.py --migrate --types posts replies --include-active
```

### Resuming after interruption

State is written to `tools/state/reindex-state.json` after every step. If the script is interrupted or fails, re-run with the same flags and the same git commit in the working tree — it will skip completed indices and resume from where it left off. In-flight Elasticsearch reindex tasks continue running server-side and are re-attached automatically on resume.

To discard saved state and start the migration from scratch:

```bash
pipenv run python reindex.py --migrate --types posts replies --reset
```

### Adding new index types

Register the new type in the `INDEX_TYPES` dict at the top of `tools/reindex.py`:

```python
INDEX_TYPES = {
    ...
    "likes": {
        "pattern": "likes-*",
        "active_alias": "likes",
    },
}
```

The script will handle discovery, reindexing, alias swaps, and state tracking automatically.

---

## Working with staging and production clusters

To set up kubectl to point at the remote control plane, do this:

```bash
gcloud container clusters get-credentials "greenearth-stage-cluster" --region "us-east1"
```

You may need to run `gcloud components install gke-gcloud-auth-plugin` first.

To see which cluster you're pointed at, run `kubectl cluster-info`

## Accessing the public dataset

Researchers can list and download our Parquet exports from this Google Cloud Storage bucket:

```text
gs://greenearth-471522-ingex-extract-prod
```

The bucket is publicly readable and uses [Requester Pays](https://docs.cloud.google.com/storage/docs/requester-pays). You must authenticate and supply **your own billing project** when listing or downloading files. Your project pays for the associated request, data retrieval, and network charges; Green Earth pays to store the source dataset. No additional access grant from Green Earth is needed.

### Available files and Perspective scores

| Filename pattern | Contents |
| --- | --- |
| `bsky_posts_*.parquet` | Posts, including text, identifiers, embeddings, and Perspective scores when available |
| `bsky_replies_*.parquet` | Replies, including text and parent/root post references |
| `bsky_likes_*.parquet` | Like events, including the liker and the liked post's URI |
| `bsky_hashtags_*.parquet` | Hourly hashtag counts |
| `bsky_inferences_*.parquet` | Other model inference outputs as JSON, keyed by post URI |

**For Perspective scores, use the posts files.** The fields are `perspective_scores` (per-attribute scores), `combined_perspective_score`, and `perspective_scored_at`. Scores are not available for every post; a missing score must not be treated as zero. The current pipeline does **not** score replies: reply files share the post schema and can contain the same columns, but those columns are unpopulated. Perspective scores are stored directly in posts files, separately from the inference exports.

Each post is also scored by a second model, Dignity in Difference's `keepmesane`, which reproduces the same attributes and covers languages Perspective does not. Its results are in `constructive_scores`, `constructive_model_id` and `constructive_scored_at`. Google shuts Perspective down on 31 December 2026, after which new posts have only these.

`combined_perspective_score` is the score used for ranking. Posts indexed since late December 2026 ([#584](https://github.com/greenearth-social/ingex/pull/584)) have it only from the second model's attributes. Before that it came from Perspective's when all of them were available, and otherwise from the second model's. `combined_perspective_score_metadata.model_id` says which (`perspective`, or a version such as `keepmesane-v1`). A combined score without metadata is a Perspective result. The two models' scores are close but not identical, so check the source before comparing scores across posts, and check `language` too: the second model is much less reliable outside English, and ranking ignores its scores there. Each timestamp describes only its own scorer.

Historical files can have different schemas, and overlapping exports can repeat records. When combining posts or replies across files, deduplicate by `at_uri`. See the [Parquet field definitions](ingest/internal/common/parquet.go) for the current schema.

### Prerequisites

1. Install the [Google Cloud CLI](https://docs.cloud.google.com/sdk/docs/install-sdk).
2. Have a Google Cloud project linked to an active billing account.
3. Your Google account must have `serviceusage.services.use` on that billing project. The **Service Usage Consumer** role (`roles/serviceusage.serviceUsageConsumer`) provides this permission; your project's administrator can grant it if needed.

### List and download files

Run the following in a Bash or zsh terminal. Sign in with the account authorized to charge your billing project, and replace `your-billing-project-id` with that project's ID, not its billing account ID:

```bash
gcloud auth login
RESEARCH_BILLING_PROJECT="your-billing-project-id"
GE_DATA_PATTERN="bsky_posts_20261103_*.parquet"
```

Set `GE_DATA_PATTERN` to select the files you need. The example selects posts by filename date (`YYYYMMDD`); `bsky_replies_202611*.parquet` would select reply files with November 2026 dates in their filenames. List the matching files and their sizes before downloading:

```bash
gcloud storage ls --long \
  "gs://greenearth-471522-ingex-extract-prod/${GE_DATA_PATTERN}" \
  --billing-project="$RESEARCH_BILLING_PROJECT"
```

Download all files matching the same pattern to a local directory. The dataset is large, so choose the file families and date ranges relevant to your research:

```bash
mkdir -p ./ingex-data
gcloud storage cp \
  "gs://greenearth-471522-ingex-extract-prod/${GE_DATA_PATTERN}" \
  ./ingex-data/ \
  --billing-project="$RESEARCH_BILLING_PROJECT"
```

Include `--billing-project` on each listing or download command. A `UserProjectMissing` error means the request did not supply a billing project. If access is denied with a billing project supplied, check that billing is active and your signed-in account has `serviceusage.services.use` on that project. See Google's [Requester Pays access instructions](https://docs.cloud.google.com/storage/docs/using-requester-pays#access) for other clients.