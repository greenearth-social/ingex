# Jetstream Ingest

This command connects to the Bluesky Jetstream WebSocket API and writes likes to Elasticsearch and follow changes to Firestore.

## Overview

The `jetstream_ingest` command:

- Connects to the Bluesky Jetstream WebSocket API
- Indexes likes, and keeps each post's `like_count` up to date
- On an unlike, writes a tombstone, deletes the like and lowers the count
- Copies posts that reach `GE_QUALITY_LIKE_THRESHOLD` likes into the quality corpus
- For the users the api tracks, records follows and unfollows in Firestore and marks their cached like history stale
- Stops indexing likes from accounts that like too fast
- Supports automatic reconnection on connection failures
- Provides graceful shutdown handling

## Configuration

Configuration is done through environment variables:

### Required

- `GE_JETSTREAM_URL` - WebSocket URL for Jetstream (default: `wss://jetstream2.us-east.bsky.network/subscribe`)
- `GE_ELASTICSEARCH_URL` - Elasticsearch cluster URL
- `GE_ELASTICSEARCH_API_KEY` - Elasticsearch API key (not required in dry-run mode)

### Optional

State and Elasticsearch:

- `GE_LOGGING_ENABLED` - Enable detailed logging (default: `true`)
- `GE_JETSTREAM_STATE_FILE` - Path to state file for cursor tracking (default: `.jetstream_state.json`); `gs://` paths also turn on [instance coordination](#instance-coordination)
- `GE_INDEX_PERIOD` - Length of each index: `week`, `hour` or `10min` (default: `10min`)

Like counts and the quality corpus:

- `GE_LIKE_COUNT_FLUSH_INTERVAL` - How often held like counts for popular posts are written (default: `10m`; `0` writes every like immediately)
- `GE_LIKE_COUNT_EXACT_BELOW` - Posts with fewer likes than this are written on every like (default: `10`; keep at or above `GE_QUALITY_LIKE_THRESHOLD`)
- `GE_LIKE_COUNT_CACHE_SIZE` - How many posts' like counts are remembered to make that decision (default: `200000`)
- `GE_QUALITY_INDEX_ENABLED` - Maintain the quality corpus (default: `true`)
- `GE_QUALITY_LIKE_THRESHOLD` - Likes a post needs to join it (default: `10`)
- `GE_QUALITY_RETENTION_AGE` - Posts older than this do not join it (default: `336h`)

Accounts that like too fast:

- `GE_LIKE_RATE_LIMIT_PER_HOUR` - Likes per hour an account may make before it is blocked (default: `2000`)
- `GE_LIKE_RATE_LIMIT_WINDOW_MIN` - Minutes over which the rate is measured (default: `5`)
- `GE_LIKE_BLOCK_DURATION_MIN` - Minutes a block lasts (default: `60`)
- `GE_BLOCKLIST_DESTINATION` - `gs://` path to export the blocked accounts to, twice per block duration (default: no export)

Firestore, for the api's per-user caches:

- `GE_FIRESTORE_PROJECT` - Project; unset turns off follow changes and like-history invalidation
- `GE_FIRESTORE_DATABASE` - Database, e.g. `greenearth-prod`
- `GE_FIRESTORE_EMULATOR_HOST` - Use the emulator at this address
- `GE_FOLLOWS_TRACKED_REFRESH_SEC` - How often the list of tracked users is reloaded (default: `3600`)
- `GE_FOLLOWS_WRITE_BUFFER` - Follow changes held in memory while waiting to be written (default: `1024`)
- `GE_HISTORY_INVALIDATION_DELAY_SEC`, `GE_HISTORY_INVALIDATION_MAX_WAIT_SEC` - See [below](#like-history-invalidation) (defaults: `40`, `120`)

## Usage

```bash
# Basic usage
./jetstream_ingest
```

## Command Line Flags

- `-dry-run` - Run without writing to Elasticsearch
- `-skip-tls-verify` - Skip TLS certificate verification (use for local development only)
- `-no-rewind` - Do not rewind to the last processed timestamp
- `-max-rewind` - Rewind at most this many minutes (default: `0`, unlimited)
- `-debug` - Enable debug logging

## Elasticsearch Index

Likes are indexed to the `likes` alias with the following structure:

```json
{
  "at_uri": "at://did:plc:xxxxx/app.bsky.feed.like/xxxxx",
  "subject_uri": "at://did:plc:yyyyy/app.bsky.feed.post/zzzzz",
  "author_did": "did:plc:xxxxx",
  "created_at": "2025-10-30T12:34:56.789Z",
  "indexed_at": "2025-10-30T12:34:57.123Z"
}
```

Unlikes add a document to `like_tombstones`. Like counts are written to `posts`, and the
quality corpus to the `posts-quality-*` indexes, which are read through the
`posts_recent_quality` alias. See the
[ingest README](../../README.md#elasticsearch-indexes) for how aliases and indexes relate.

## Features

### Automatic Reconnection

The client automatically reconnects if the WebSocket connection is lost, with a 5-second backoff between attempts.

### Batch Processing

Likes are batched and indexed in groups of 100 to optimize Elasticsearch performance.

### Like Count Coalescing

Every like-count update re-indexes the whole post, including its embedding vectors, so writing each like as it arrives is the most expensive part of like ingestion. Posts with fewer than `GE_LIKE_COUNT_EXACT_BELOW` likes, or whose count the service hasn't seen yet, are still written on every like, which keeps small counts exact and quality-corpus promotion immediate. More popular posts have their likes summed in memory and written every `GE_LIKE_COUNT_FLUSH_INTERVAL`.

Held counts are written on shutdown, ten chunks at a time so a full interval's worth (~25 000 posts in prod) fits in the five-second drain. A periodic flush interrupted by shutdown hands back whatever it hadn't sent, so the shutdown flush covers it too. Anything that still doesn't finish is lost, since the cursor has already moved past those likes, and is reported as `like_counts.flush_abandoned_count` with an error log. A crash skips the shutdown flush entirely, so popular posts can drift low by up to one interval's likes per crash, which is accepted.

### Like-History Invalidation

The API caches each user's recent like history in Firestore
(`user_history_cache`), which feeds its two-tower retrieval and heavy ranker.
For the users it tracks for follow deltas (`precompute_artifacts`), jetstream
marks that cache stale (`invalidated_at`) when one of them likes or unlikes a
post, so the API can keep the history for hours otherwise (api#602).

A newly indexed like is only searchable after the likes index refreshes
(30 s), so a user is marked once `GE_HISTORY_INVALIDATION_DELAY_SEC` (default
40) has passed since their latest indexed like, and at least every
`GE_HISTORY_INVALIDATION_MAX_WAIT_SEC` (default 120) while they keep liking.
It uses the same Firestore client as follow deltas, so it is off when
`GE_FIRESTORE_PROJECT` is unset. Metrics: `jetstream.history_invalidations_count`
and `jetstream.history_invalidation_failures_count`.

### Graceful Shutdown

The service responds to SIGINT and SIGTERM by stopping intake, allowing up to five seconds to drain queued work and save the cursor, then releasing ownership. Drain, lease release, and the final metric export are each bounded so the whole sequence fits inside Cloud Run's 10-second window between SIGTERM and SIGKILL; if the release is cut off anyway, the successor takes over when the lease expires.

### Instance Coordination

For GCS state paths, instances acquire a renewable lease at `<state path>.lease` before loading the cursor or starting ingestion. The lease lasts 60 seconds and is renewed every 20 seconds using GCS generation preconditions. Other instances remain healthy and check for ownership every five seconds. A failed renewal stops ingestion; a separate deadline stops work ten seconds before the confirmed expiry if renewal stalls. Local state paths skip ownership coordination and assume a single process.

The first deployment of this version requires a controlled cutover: stop all instances running the old timestamp-based coordination code before starting the lease version. Old instances do not honor the lease. Later deployments between lease-aware versions can hand off through the lease normally. This coordinates ownership; it does not make event processing exactly once.

### Use of the Jetstream cursor

By default, the service will use the Jetstream cursor to rewind to the last processed timestamp. This helps to
guarantee that we don't miss any data.

## Notes

- Only likes, unlikes, follows and unfollows are processed.
- Connection failures trigger automatic reconnection with logging for visibility.
- Starting the service with rewind enabled (default) might result in processing a large number of entries
  very quickly, as it catches up.

## Building

```bash
go build -o jetstream_ingest ./cmd/jetstream_ingest
```

## Example

```bash
export GE_JETSTREAM_URL="wss://jetstream2.us-east.bsky.network/subscribe"
export GE_ELASTICSEARCH_URL="https://localhost:9200"
export GE_ELASTICSEARCH_API_KEY="your-api-key"
export GE_LOGGING_ENABLED="true"

./jetstream_ingest
```
