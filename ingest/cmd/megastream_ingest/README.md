# Megastream Ingest

This command processes BlueSky content from Megastream SQLite databases and indexes them in Elasticsearch.

## Overview

The `megastream_ingest` command:

- Reads JSON-formatted, hydrated BlueSky posts with sentence embeddings from Megastream SQLite databases
- Supports both local filesystem and S3 as data sources
- Handles both one-time ingestion and continuous monitoring (spool mode)
- Batches posts and indexes them to Elasticsearch (`posts` and `replies`)
- Adds post-tower embeddings and scores to posts that are not replies
- Also indexes per-post inference data (sentiment, toxicity, topic, embeddings, etc.) to the `inferences` index
- Counts hashtags per hour in the `hashtags` index
- Saves a cursor, so that a restart resumes after the last processed file
- Provides graceful shutdown handling

## Topic scores

`topic_scores` contains topic-classification scores computed upstream by Graze,
not by ingex. We extract them from the Megastream inference JSON at:

```text
inferences["text"]["message.commit.record.text"]["topic"]
```

Only the post-body analysis is used. Embedded-link titles and descriptions can
have their own topic analyses, but those are not substituted for body scores.

Model documentation (checked September 9, 2026):

- [Graze editor documentation](https://www.graze.social/docs/editor-documentation),
  under **Topic Analysis**, lists the 19 topic categories, including
  `News & Social Concern`, and links to the model below.
- [CardiffNLP tweet-topic model card](https://huggingface.co/cardiffnlp/twitter-roberta-base-dec2021-tweet-topic-multi-all)
  documents `cardiffnlp/twitter-roberta-base-dec2021-tweet-topic-multi-all`,
  including its training data and multilabel classification usage.

These links identify Graze's documented topic-analysis model, not a guaranteed
model revision for every Megastream record. Ingex consumes the supplied scores
and does not run, pin, or verify the upstream model version.

Ingex retains all supplied finite numeric scores in `[0, 1]`, without applying a
positive-label threshold. Invalid entries (including explicit `null` values) are
dropped and counted, with rate-limited error summaries. An absent body-topic
analysis is not an error; for example, an empty-body post containing only an
image or link may have no body scores. Missing scores are not replaced with zero.

## Configuration

Configuration is done through environment variables and command line flags.

### Command Line Flags

- `--source` - Source of SQLite files: `local` or `s3` (default: `local`)
- `--mode` - Ingestion mode: `once` (single run) or `spool` (continuous polling) (default: `once`)
- `--dry-run` - Run without writing to Elasticsearch (for testing). It still connects to it, and saves the cursor
- `--skip-tls-verify` - Skip TLS certificate verification (local development only)
- `--no-rewind` - Do not rewind to the last processed timestamp on startup (drops intervening data)
- `--max-rewind` - Rewind at most this many minutes on startup (default: `0`, unlimited)
- `--startup-with-last-file` - Start with the most recent file, whatever the saved cursor says
- `--debug` - Enable debug logging
- `--no-perspective` - Skip Perspective API scoring of posts
- `--no-did` - Skip Dignity in Difference (DiD) scoring of posts

### Environment Variables

**Required:**

- `GE_ELASTICSEARCH_URL` - Elasticsearch cluster endpoint
- `GE_ELASTICSEARCH_API_KEY` - Elasticsearch API key that can write the indexes below (not needed with
  `--dry-run`). `scripts/k8s_recreate_api_keys.sh` creates one
- `GE_INFERENCE_BASE_URL`, `GE_INFERENCE_API_KEY` - see [Post-Tower Embeddings](#post-tower-embeddings) (not needed with `--dry-run`)
- `GE_DID_API_KEY` - see [DiD Scoring](#did-scoring) (not needed with `--no-did` or `--dry-run`)

**For Local Source (`--source local`):**

- `GE_LOCAL_SQLITE_DB_PATH` - Directory containing `.db.zip` files to process. Each file is **deleted** once processed, with `--dry-run` too, so point it at a copy of the samples in `test_data/megastream`

**For S3 Source (`--source s3`):**

- `GE_AWS_S3_BUCKET` - S3 bucket name containing SQLite files
- `GE_AWS_S3_PREFIX` - S3 key prefix (folder path)
- `GE_AWS_REGION` - AWS region (default: `us-east-1`)

**Optional:**

- `GE_LOGGING_ENABLED` - Enable/disable logging (default: `true`)
- `GE_SPOOL_INTERVAL_SEC` - Polling interval in seconds for spool mode (default: `60`)
- `GE_MEGASTREAM_STATE_FILE` - Path to state file for cursor tracking (default: `.megastream_state.json`)

#### Post-Tower Embeddings

The service calls the inference service's
post tower for each new non-reply post (inputs: the post's
`all_MiniLM_L12_v2` content embedding and author DID) and stores the resulting
128-dim post embedding on the posts index as `embeddings.ge_post_embedding`.
Failures are fail-open: posts are still indexed without the field. Disabled in
`--dry-run` mode.

- `GE_INFERENCE_BASE_URL` - Inference service base URL (e.g. `https://inference-stage.greenearth.social`). Required except with `--dry-run`
- `GE_INFERENCE_API_KEY` - Inference service API key (GSM secret `inference-api-key-{env}`). Required except with `--dry-run`
- `GE_INFERENCE_TIMEOUT` - Per-request HTTP timeout (default: `10s`)
- `GE_INFERENCE_CHUNK_SIZE` - Posts per inference request; must not exceed the server's `GE_INFERENCE_MAX_BATCH` (default: `64`)
- `GE_INFERENCE_MAX_CONCURRENCY` - Concurrent inference requests (default: `8`)
- `GE_INFERENCE_RETRY_MAX` - Retries beyond the first attempt for transient failures (default: `3`)

> **Rollout ordering:** the `ge_post_embedding` dense_vector mapping must be
> deployed to the posts index template (`index/deploy.sh <env> --ctypes schema`,
> then wait for the next index rollover or PUT the mapping onto the current
> write index) *before* deploying a version of this service that writes it. Otherwise Elasticsearch dynamically maps the field as `float`, which
> cannot serve kNN queries and requires a reindex to fix.

**Perspective Scoring (optional):**

When `GE_PERSPECTIVE_API_KEY` is set, each new non-reply post is scored by
Google's Perspective API and the result is stored on the posts index as
`perspective_scores` (the 15 raw PRC attribute scores, or 4 for non-English text), `combined_perspective_score`
(the weighted PRC score in `[0, 1]`), and `perspective_scored_at`.

DiD scores every post as well (next section), and the two sets of raw scores are
stored side by side. `combined_perspective_score` is computed from DiD's only: a
post DiD did not score has none, even if Perspective scored it. Ranking then
behaves as it will once Perspective shuts down on 2026-12-31. Older posts may
have Perspective's instead. `combined_perspective_score_metadata` says which, in
`model_id` (`perspective` or a DiD version such as `keepmesane-v1`), with
`data_complete: true` because a combined score is only ever computed from all 15.
A combined score without metadata predates it and is Perspective's. The score and its metadata travel
together into the quality corpus and Parquet exports.

This exists so the api does not have to score candidates on the serving path,
and so we accumulate a complete attribute-score corpus before the Perspective
API sunsets in January — see greenearth-social/api#368. Replies are not scored.

Each scorer's timestamp describes only its own outcome:

| fields | meaning |
|---|---|
| `perspective_scored_at`, `perspective_scores` with 15 keys | Perspective scored it |
| `perspective_scored_at`, `perspective_scores` with 4 keys | not English: Perspective scored only the multilingual attributes (below) |
| `perspective_scored_at` only | Perspective cannot score it: no text, or a language no attribute supports (Thai, Turkish) |
| no `perspective_scored_at` | no answer from Perspective. `backfill_perspective` retries it |
| `constructive_scored_at`, `constructive_scores` | DiD scored it, and supplied the combined score |
| `constructive_scored_at` only | no text to score |
| no `constructive_scored_at` | no answer from DiD. `backfill_did` retries it |

A post that has text but no combined score got no answer from DiD. The api
scores it live with DiD if its `language` is `en` and `perspective_scored_at` is
not set.

**Non-English posts.** Every `*_EXPERIMENTAL` attribute in the PRC formula is
English-only, and the API rejects a whole request if any one requested attribute
does not support the detected language — between a third and over half of posts,
depending on the hour. When that happens ingest retries once with just
`toxicity`, `identity_attack`, `insult` and `threat`, which cover most major
languages, and stores those raw scores. DiD supplies the combined score, though
the api does not rank by it (see **Language** below). The PRC score over four of
fifteen attributes is a different quantity, and mixing the two would rank posts
by language. The retry draws from the same rate limiter;
`perspective.score.multilingual_count` counts successes, and
`multilingual_unsupported_count`, `multilingual_skipped_count` and
`multilingual_failed_count` the rest, all of which stamp the post unscorable by
Perspective. Posts stamped unscorable before the retry existed are not revisited
by Perspective scoring.

`backfill_perspective` writes to the concrete index each post lives in, taken
from the scan's `_index`, not to `--source-index`. That flag is normally the
`posts_recent` alias, and a bulk update addressed to an alias is routed to the
alias's *write* index — so with a weekly index per retention period, every post
outside the current week would come back `document_missing`, which the write
path counts as routine. Watch `es.update_perspective_scores.missing_count`
against `updated_count`: routine one at a time, a misroute in bulk.

The stamp without scores matters more than it looks: without it, every image-only
post would be re-submitted on every backfill run, forever.

Failures are fail-open: posts are still indexed with no perspective fields.
Disabled in `--dry-run` mode and by `--no-perspective`, and gated on the
destination index mapping the fields (below).

- `GE_PERSPECTIVE_API_KEY` - Perspective API key (GSM secret `perspective-api-key-{env}`); unset disables scoring
- `GE_PERSPECTIVE_HOST` - API host override (default: `https://commentanalyzer.googleapis.com`); the devenv points this at its local stub
- `GE_PERSPECTIVE_QPS` - Token-bucket refill rate, this service's share of the shared quota (default: `250` in prod, `15` in stage)
- `GE_PERSPECTIVE_ON_QUOTA` - `wait` to throttle ingest, `skip` to index posts unscored (default: `wait`)
- `GE_PERSPECTIVE_TIMEOUT` - Per-request HTTP timeout (default: `2s`)
- `GE_PERSPECTIVE_MAX_CONCURRENCY` - Concurrent scoring requests (default: `32`)
- `GE_PERSPECTIVE_RETRY_MAX` - Retries beyond the first attempt, for `5xx` only — `429` is never retried (default: `2`)

> **Quota is shared.** The Perspective quota is 36 000 requests/minute (600 QPS)
> per GCP project, shared by prod and stage ingest, the api's serving path, and
> offline scoring jobs (notebooks, dataset backfills) on the same key:
>
> | Slice | RPM | Set by |
> |---|---|---|
> | prod ingest | 15 512 | `GE_PERSPECTIVE_QPS=250` |
> | stage ingest | 1 412 | `GE_PERSPECTIVE_QPS=15` |
> | api serving | 3 000 | `GE_PERSPECTIVE_QPM` in the api |
> | buffer | 300 | — |
> | offline jobs | ~15 776 | unenforced; whatever is left |
>
> Serving is only a backstop for posts ingest has not scored, so it gets a
> small slice. Prod ingest's is sized for the multilingual retry (below), which
> adds roughly one request per non-English post.
>
> That 15 512 is `250 × 60 + 512`, not `250 × 60`. The limiter is a token bucket
> whose burst is one megastream batch (`perspectiveBurst`), and a bucket admits
> `B + R×T` over a window `T` — so the burst is part of the minute's ceiling and
> the refill rate was picked to leave room for it. **Changing either number
> means redoing that sum.** The buffer covers the inexactness of independent limiters in
> separate processes; raising any slice spends the offline headroom first.
> Serving also sees spikes ingest does not. `wait` keeps ingest inside its slice by slowing
> it down; switch to `skip` when serving needs the budget more than the corpus
> does, then recover the gap with `backfill_perspective`.
>
> **Burst is what makes a batch prompt; the rate only bounds sustained draw.**
> Perspective meters per minute, so pacing a batch across a per-second allowance
> buys nothing it asks for. Measured in stage at the old one-second burst: a
> 236-post batch took ~14s to admit while the API calls themselves averaged
> 93ms, against the 30s context in `dispatchIndexPosts` that also covers
> embeddings and the ES write. With a batch-sized burst the same batch is
> admitted at once and the refill rate still caps the long-run average. The
> serving path already sends Perspective bursts of this shape on every ranking
> request.
>
> **Stage draws on the same pool.** Both environments deploy into one GCP
> project and Perspective quota is per project, so those two slices are really
> four claims on one 36 000. Stage keeps a much lower rate (`15`): its sustained
> draw is ~2 QPS, the burst is what makes its batches prompt, and a low ceiling
> still bounds a runaway. Its worst minute is `15 × 60 + 512 = 1 412`.

> **Rollout ordering:** as with `ge_post_embedding`, deploy the posts index
> template first — but the service enforces this rather than trusting it.
>
> An index template applies only when an index is *created*, so the period
> index already being written to when the template lands does not have the new
> fields, and the template alone cannot give them to it. Writing anyway would
> let Elasticsearch infer the types from whichever document arrives first, and
> Go renders `float64(0)` as the JSON integer `0`: a maximally toxic post
> arriving first maps `combined_perspective_score` as a `long`, after which
> every fractional score is silently truncated to `0` in the index — accepted,
> not rejected — and a field's type cannot be changed in place. `_source` keeps
> the true value so serving still reads the right number, but the field is
> mapped `index: true` so that it can be queried and aggregated, and that would
> quietly return nonsense.
>
> So scoring is **gated on the mapping**: before writing, the service checks
> that the current period index maps `combined_perspective_score`,
> `combined_perspective_score_metadata.model_id`,
> `combined_perspective_score_metadata.data_complete`, `perspective_scored_at`
> and `perspective_scores.*` as the template declares
> them. While it does not, posts are indexed unscored — the same state as never
> having been scored, so `backfill_perspective` can collect them later. The check re-runs each minute alongside `EnsureIndex`,
> so a deploy landing mid-period needs no intervention: the next period index is
> created from the current template and scoring starts at the boundary.
>
> `perspective.index_gate.ready` is `1` when scoring is live and `0` while
> gated. Expect `0` for the remainder of the period after a mid-period deploy;
> `0` past the following boundary means the template never landed.

**Adding the fields to existing indices.** Deploy the posts and quality-post
templates, then add the new mappings to the indices that already exist, before
deploying writers or running backfills: quality promotion and backfill writes do
not check the mapping first. This changes no existing scores. The raw
`constructive_*` fields belong only in the posts indices, hence two requests.

```http
PUT /posts-*/_mapping
{
  "properties": {
    "combined_perspective_score_metadata": {
      "type": "object",
      "dynamic": false,
      "properties": {
        "model_id": {"type": "keyword"},
        "data_complete": {"type": "boolean"}
      }
    },
    "language": {"type": "keyword"}
  }
}

PUT /posts-*,-posts-quality-*/_mapping
{
  "properties": {
    "constructive_model_id": {"type": "keyword"},
    "constructive_scored_at": {"type": "date", "format": "iso8601"},
    "constructive_scores": {
      "type": "object",
      "dynamic": false,
      "properties": {
        "affinity_experimental": {"type": "float", "index": false},
        "alienation_experimental": {"type": "float", "index": false},
        "compassion_experimental": {"type": "float", "index": false},
        "curiosity_experimental": {"type": "float", "index": false},
        "fearmongering_experimental": {"type": "float", "index": false},
        "generalization_experimental": {"type": "float", "index": false},
        "identity_attack": {"type": "float", "index": false},
        "insult": {"type": "float", "index": false},
        "moral_outrage_experimental": {"type": "float", "index": false},
        "personal_story_experimental": {"type": "float", "index": false},
        "reasoning_experimental": {"type": "float", "index": false},
        "respect_experimental": {"type": "float", "index": false},
        "scapegoating_experimental": {"type": "float", "index": false},
        "threat": {"type": "float", "index": false},
        "toxicity": {"type": "float", "index": false}
      }
    }
  }
}
```

**Metrics.** `perspective.rate_limit.wait_ms` rises first when the budget starts
binding; `perspective.rate_limit.throttled_count` shows how often. A non-zero
`perspective.rate_limit.skipped_count` means posts were indexed unscored and a
`backfill_perspective` run is owed. `perspective.index_gate.ready` at `0` means
nothing is being scored at all — see rollout ordering above.

Read `skipped_count` against `perspective.rate_limit.deadline_skipped_count`,
which is the subset shed because the batch ran out of scoring budget rather than
because the rate refused them. **Bursty is the mechanism working; sustained is a
problem.** A spike defers work out of a contended window, and the backfill
collects it later. A steady rate means the configured `GE_PERSPECTIVE_QPS` is
genuinely too low and the unscored backlog will outrun the backfill. The two
look identical on `skipped.count` alone.

**Contention behaviour.** Scoring gets at most half a batch's remaining time
(`scoringBudgetFraction`); the rest belongs to the Elasticsearch write, which
runs after `enrich.Wait()` on the same context. That is not a latency
preference — a timed-out `BulkIndex` drops the batch's posts, and posts matter
more than the advisory scores on them. Posts past the budget are left unstamped
for the backfill.

A `429` from Perspective is **not retried**. It means the shared quota is
contended, and a retry adds load to exactly that window — with
`GE_PERSPECTIVE_RETRY_MAX` at 2, one post could become three requests and two
backoffs inside a batch that is already short on deadline. `5xx` is still
retried; that is a transient fault, not contention.

**Outages.** After 20 failed attempts in a row, calls to Perspective pause for
30 seconds, then one probe decides whether to resume. Without this, a dead API
costs every batch its full scoring budget in timeouts and retries.
`perspective.circuit.open_gauge` is `1` while paused, and
`perspective.score.unavailable_count` counts the posts passed over. Perspective
shuts down on 2026-12-31: from then on the gauge stays at `1` until
`GE_PERSPECTIVE_API_KEY` is removed.

#### DiD Scoring

Each new non-reply post is also scored by
[Dignity in Difference](https://models.dignityindifference.org/docs/), whose
`keepmesane` model reproduces the same 15 attributes in any language. Results are
stored as `constructive_scores`, `constructive_model_id` and
`constructive_scored_at`, alongside Perspective's rather than instead of them.

It fails open like Perspective scoring, under the same time budget and with the
same kind of pause (after 5 failed requests in a row, since each carries many
posts), so either service can be down without holding ingest up. A post DiD did
not answer for is indexed without its fields.

To fill the gap an outage leaves, run `backfill_did` over it. The window is when
the posts were indexed. Start with `--dry-run --max-posts 100`, and run
`backfill_quality_index` afterwards to refresh the quality corpus:

```bash
go run ./cmd/backfill_did --since 2027-01-14T09:00:00Z --until 2027-01-14T11:30:00Z
```

It takes 20 texts/s of the shared limit (`--tps`), so a full day of posts takes
about a day, stops if DiD stops answering, and can be re-run. It records each
post's `language` too, and leaves any combined score the post already has.

**Language.** DiD tracks Perspective closely in English, but much less so in
other languages: on a stage sample the two correlated at 0.99 on toxicity for
English posts and 0.70 for the rest, and for the eleven English-only attributes
there is nothing to compare with. So ingest records each post's `language`
(ISO 639-1, or `und` when there are no words or too few to tell), and the api
uses a DiD combined score only when it is `en`. Other posts rank as if they had
no score, which is how Perspective's refusal of them has always worked. The DiD
scores are stored either way.

Detection runs in process with `lingua-go`, ignoring links, mentions and
hashtags. It is meant for telling English from the rest, so do not rely on it to
tell, say, Spanish from Portuguese. Against Perspective's own verdicts it
recognises 95% of English posts, and mistakes for English about 1% of those it
rated in another language and 3% of those it could not rate at all. Its models
add several seconds to startup and about 800 MB to memory use; without DiD
scoring (`--no-did`) they are not loaded, and `language` is not written.

- `GE_DID_API_KEY` - API key (GSM secret `did-api-key-{env}`). Required, except with `--no-did` or `--dry-run`
- `GE_DID_HOST` - API host override (default: `https://models.dignityindifference.org`); the devenv points this at its local stub
- `GE_DID_MODEL` - Model version (default: `keepmesane-v1`). Pinned, so a new release does not change scores by itself
- `GE_DID_TPS` - This service's share of the account's limit, in texts per second (default: `150`; `20` in stage)
- `GE_DID_BURST` - Texts admitted at once after a quiet spell (default: `128`)
- `GE_DID_BATCH_SIZE` - Texts per request (default: `32`)
- `GE_DID_MAX_CONCURRENCY` - Concurrent requests (default: `4`)
- `GE_DID_TIMEOUT` - Per-request HTTP timeout (default: `5s`)
- `GE_DID_RETRY_MAX` - Retries beyond the first attempt (default: `2`). A `429` is retried after its `Retry-After`, if the batch has time

> **The limit is shared.** It counts texts, not requests, across everything using
> the account: 200 texts/s, split as prod ingest 150, stage ingest 20, and 30 for
> the api and backfills. `GET /api/v1/me` returns the account's real limits.
> Ingest averages ~20 posts/s with bursts of ~60, so its share binds only while
> catching up on a backlog, which it then slows down.

**Metrics.** `did.circuit.open_gauge` at `1` means DiD is down.
`did.index_gate.ready_gauge` at `0` means the index does not map the fields, so
nothing is being scored. `did.rate_limit.wait_ms` rising means the share above is
too small, and `did.score.rate_limited_count` means the shares together exceed
the account's limit. `posts.did.skipped_count` and `posts.did.failed_count` count
posts indexed without DiD scores, and `posts.combined_score.did_count` those with
a combined score.

## Usage

### Basic Usage

```bash
# Process local SQLite files once
./megastream_ingest --source local --mode once

# Continuously monitor and process new local files
./megastream_ingest --source local --mode spool

# Process files from S3 once
./megastream_ingest --source s3 --mode once

# Dry-run mode (no writes to Elasticsearch)
./megastream_ingest --source local --mode once --dry-run

# Skip TLS verification (local development only)
./megastream_ingest --source local --mode once --skip-tls-verify

# Start from current time, ignoring any saved cursor
./megastream_ingest --source local --mode spool --no-rewind
```

## Elasticsearch Indexes

The command writes through these aliases. See the
[ingest README](../../README.md#elasticsearch-indexes) for how the indexes behind them
are named and rotated.

| Alias | Contents |
|---|---|
| `posts` | Posts that are not replies, with embeddings and scores |
| `replies` | Replies, with `thread_root_post` and `thread_parent_post`, but no post-tower embedding or scores |
| `post_tombstones`, `reply_tombstones` | Deleted posts and replies |
| `inferences` | Each post's full Megastream inference JSON |
| `hashtags` | Count of each hashtag per hour |

A post looks like this. The full list of fields is `PostDoc` in
`internal/common/elasticsearch_docs.go`:

```json
{
  "at_uri": "at://did:plc:xxxxx/app.bsky.feed.post/xxxxx",
  "author_did": "did:plc:xxxxx",
  "content": "Post text content",
  "created_at": "2025-10-30T12:34:56.789Z",
  "quote_post": "at://did:plc:yyyyy/app.bsky.feed.post/zzzzz",
  "embeddings": {
    "all_MiniLM_L12_v2": [0.123, 0.456, ...],
    "ge_post_embedding": [0.789, 0.012, ...]
  },
  "indexed_at": "2025-10-30T12:34:57.123Z"
}
```

And a tombstone:

```json
{
  "at_uri": "at://did:plc:xxxxx/app.bsky.feed.post/xxxxx",
  "author_did": "did:plc:xxxxx",
  "deleted_at": "2025-10-30T12:34:56.789Z",
  "indexed_at": "2025-10-30T12:34:57.123Z"
}
```

## Features

### Batch Processing

Posts are batched and indexed in groups of 512 to optimize Elasticsearch performance.

### Cursor-Based Resumption

The service maintains a state file (`.megastream_state.json`) that tracks the last processed timestamp. On startup:

- **With rewind enabled (default)**: Processes files from the last saved timestamp onward, preventing data loss during restarts
- **With `--max-rewind`**: The same, but goes back at most that many minutes
- **With `--startup-with-last-file`**: Processes the most recent file, then anything newer
- **With `--no-rewind`**: Processes only files timestamped from "now" onward, skipping any intervening data
- **No cursor saved**: Processes only files timestamped from "now" onward

If several of these flags are set, only one counts: `--no-rewind` first, then `--max-rewind`,
then `--startup-with-last-file`.

Files are named in the format `mega_jetstream_YYYYMMDD_hhmmss.db.zip`, and the timestamp is extracted from the filename to determine which files to process.

### Delete Handling

When a delete operation is detected:

1. A tombstone document is created in `post_tombstones` and in `reply_tombstones`, because the event does not say whether it was a reply
2. The original document is deleted from `posts` and `replies`

### Graceful Shutdown

The service responds to SIGINT and SIGTERM signals, completing the current batch before shutting down.

## Examples

### Local Development

```bash
# Set up environment
cp -r test_data/megastream /tmp/megastream   # processed files are deleted
export GE_LOCAL_SQLITE_DB_PATH=/tmp/megastream
export GE_ELASTICSEARCH_URL="https://localhost:9200"
export GE_ELASTICSEARCH_API_KEY="your-api-key"
export GE_INFERENCE_BASE_URL="https://inference-stage.greenearth.social"
export GE_INFERENCE_API_KEY="your-inference-api-key"
export GE_LOGGING_ENABLED="true"

# Run against local ES cluster. Without --startup-with-last-file and with no saved
# cursor, files older than now are skipped.
./megastream_ingest --source local --mode once --skip-tls-verify --no-did --startup-with-last-file
```

### S3 Source

```bash
# Set up environment
export GE_AWS_S3_BUCKET="my-bucket"
export GE_AWS_S3_PREFIX="megastream/databases/"
export GE_AWS_REGION="us-west-2"
export GE_ELASTICSEARCH_URL="https://my-cluster.es.amazonaws.com:9200"
export GE_ELASTICSEARCH_API_KEY="your-api-key"

# Run once
./megastream_ingest --source s3 --mode once
```

### Continuous Monitoring

```bash
# Monitor local directory every 5 minutes
export GE_SPOOL_INTERVAL_SEC="300"
export GE_LOCAL_SQLITE_DB_PATH="/data/megastream"
export GE_ELASTICSEARCH_URL="https://localhost:9200"
export GE_ELASTICSEARCH_API_KEY="your-api-key"

./megastream_ingest --source local --mode spool
```

## Building

```bash
# From the ingest directory
go build -o megastream_ingest ./cmd/megastream_ingest

# Or run directly
go run ./cmd/megastream_ingest --source local --mode once
```

## Testing

```bash
# Unit tests for common libraries
go test ./internal/common -v

# Integration test with sample data (dry-run)
cp -r test_data/megastream /tmp/megastream   # processed files are deleted
export GE_LOCAL_SQLITE_DB_PATH=/tmp/megastream
export GE_ELASTICSEARCH_URL="https://localhost:9200"
go run ./cmd/megastream_ingest --source local --mode once --dry-run --skip-tls-verify --startup-with-last-file
```

## Data Source

Megastream SQLite databases contain hydrated BlueSky posts with:

- Full post content and metadata
- Thread relationships (root, parent)
- Quote post references
- Pre-computed sentence embeddings (MiniLM-L6-v2 and MiniLM-L12-v2)
- Deletion markers

Chunks arrive in the bucket at roughly one per five minutes, ~115 MB and
~4,000 rows each (~800 chunks/day). Adjacent chunks can repeat an `at_uri` —
typically a post created in one and deleted in the next — so consumers that
aggregate across chunks should deduplicate.

Despite the `.db.zip` suffix, current chunks are **raw SQLite**; older
archived chunks are real zip archives. The spooler sniffs the magic bytes
(`isZipFile` in `internal/megastream_ingest/spooler.go`) and handles both, so
the suffix alone tells you nothing about the encoding.

Each file holds an `enriched_posts` table:

- `id` - autoincrement row id
- `at_uri` - AT Protocol URI for the post
- `did` - Decentralized Identifier of the author
- `time_us` - jetstream event timestamp, microseconds
- `raw_post` - JSON blob with post data (see below)
- `inferences` - JSON blob with embeddings and per-post model outputs
- `enriched_metadata` - JSON blob recording which models ran
- `created_at` - when the row was written

### What we read, and what we leave behind

`internal/common/megastream_message.go` extracts roughly fifteen fields and
discards the rest. The unread remainder is substantial, and worth knowing
about before adding a feature that assumes we'd have to go fetch it:

- `raw_post.hydrated_metadata.user` - the author's full
  `profileViewDetailed`: `labels[]` (moderation and self-labels applied to the
  account), `followers_count`, `follows_count`, `posts_count`, `created_at`,
  `handle`, `description`. None of it reaches Elasticsearch.
- `raw_post.message.commit.record.langs` - declared post languages. About 27%
  of posts declare something other than `en`.
- `raw_post.message.commit.record.labels` - author **self**-labels on the post
  (`porn`, `sexual`, `graphic-media`, `nudity`).
- `inferences.text.<field-path>.*` - per-post classifier outputs keyed by which
  text was analyzed: `moderation`, `toxicity`, `marketing_check`, `topic`,
  `sentiment`, `emotion_sentiment`, `financial_sentiment`,
  `language_detection`, `text_arbitrary`. Posts get only the embeddings and `topic`;
  the whole blob goes to the `inferences` index, which is not searchable by its contents.

`scripts/megastream_drop_analysis.py` reads these directly from the chunks and
reports what share of ingested posts they would let us skip. Note that
`marketing_check` did not discriminate spam in sampling — see that script's
docstring before relying on it.

### Fetching chunks by hand

The bucket is **requester-pays**, so `aws` calls need `--request-payer
requester` (the spooler passes `RequestPayer: "requester"` for the same
reason) and the transfer is billed to us — about 90 GB for a full day.

```bash
set -a && . ingest/.env && set +a   # AWS credentials
aws s3api list-objects-v2 --bucket graze-mega-02 --prefix mega/ \
  --request-payer requester --query 'Contents[*].Key' --output text | sort | tail -5
```
