# Extract - Elasticsearch Export Utility

Export data from Elasticsearch to Parquet files for analysis and archival.

## Usage

```bash
./extract [flags]
```

## Flags

- `--dry-run`: Preview export without writing files (default: false)
- `--skip-tls-verify`: Skip TLS verification (local development only, default: false)
- `--output-path PATH`: Override output directory (default: from GE_PARQUET_DESTINATION)
- `--window-size-min MINUTES`: Time window in minutes from now (e.g., 240 for 4-hour lookback). Overrides start-time and end-time if set.
- `--start-time TIME`: Start time for export window in RFC3339 format (e.g., 2025-01-01T00:00:00Z)
- `--end-time TIME`: End time for export window in RFC3339 format (e.g., 2025-12-31T23:59:59Z)
- `--skip-inferences`: Skip exporting inferences for exported posts (default: false)

## Environment Variables

- `GE_ELASTICSEARCH_URL`: ES cluster URL (required)
- `GE_ELASTICSEARCH_API_KEY`: ES API key (needed for any cluster with security on)
- `GE_ELASTICSEARCH_TLS_SKIP_VERIFY`: Skip TLS verification (default: false)
- `GE_PARQUET_DESTINATION`: Output destination - supports local paths (./output) or GCS paths (gs://bucket/path)
- `GE_PARQUET_MAX_RECORDS`: Max records per file; 0 puts everything in one file (default: 100000)
- `GE_EXTRACT_FETCH_SIZE`: Documents per Elasticsearch request (default: 1000)
- `GE_EXTRACT_INDICES`: Comma-separated list of indices to export (default: "posts"). The name decides the format: it must contain `replies`, `post`, `like` or `hashtag`
- `GE_LOGGING_ENABLED`: Enable logging (default: true)

## Examples

### Export full posts index to local directory

```bash
export GE_ELASTICSEARCH_URL="https://es.example.com:9200"
export GE_ELASTICSEARCH_API_KEY="your-api-key"
./extract --output-path ./exports
```

### Export to Google Cloud Storage

```bash
export GE_ELASTICSEARCH_URL="https://es.example.com:9200"
export GE_ELASTICSEARCH_API_KEY="your-api-key"
export GE_PARQUET_DESTINATION="gs://my-bucket/exports/"
./extract
```

### Export with rolling time window (last 4 hours)

```bash
./extract --window-size-min 240
```

### Export multiple indices with rolling time window

```bash
GE_EXTRACT_INDICES="posts,likes,replies" ./extract --window-size-min 240
```

### Export with fixed time window

```bash
./extract --start-time "2025-01-01T00:00:00Z" --end-time "2025-01-31T23:59:59Z"
```

### Dry-run to preview

```bash
./extract --dry-run --window-size-min 60
```

### Local development with self-signed certs

```bash
./extract --skip-tls-verify --output-path ./test_output
```

### Export from different indices with time range

```bash
GE_EXTRACT_INDICES="posts_v2,likes_v2" ./extract --output-path ./v2_exports --start-time "2025-10-01T00:00:00Z"
```

### Export only posts after a specific date

```bash
./extract --start-time "2025-12-01T00:00:00Z"
```

### Export only posts before a specific date

```bash
./extract --end-time "2025-11-30T23:59:59Z"
```

## Output Format

The command exports data to Parquet files with timestamp-based naming:
- `bsky_posts_20251012_090556.parquet`
- `bsky_posts_20251012_120823.parquet`
- `bsky_replies_20251012_120823.parquet` (for replies index)
- `bsky_likes_20251012_150430.parquet` (for likes index)
- `bsky_hashtags_20251012_150430.parquet` (for hashtags index)
- `bsky_inferences_20251012_150430.parquet` (automatically alongside posts, unless `--skip-inferences` is set)
- etc.

The timestamp in the filename reflects the `record_created_at` of the most recent post in the file (posts are sorted chronologically). Inferences are exported as a byproduct of post exports, keyed by the at_uris of the exported posts.

Each file contains up to `GE_PARQUET_MAX_RECORDS` records (or all of them if that is 0).

### Parquet Schema

**Posts and replies** (`bsky_posts_*.parquet`, `bsky_replies_*.parquet`):

- `did`: Author DID (BlueSky user identifier)
- `at_uri`: AT-URI of the post or reply
- `embed_quote_uri`: Quoted post URI (if quote post)
- `inserted_at`: Timestamp when indexed in Elasticsearch
- `record_created_at`: Post creation timestamp
- `record_text`: Post content/text
- `contains_images`: Required, non-null boolean copied from Elasticsearch
- `contains_video`: Required, non-null boolean copied from Elasticsearch
- `reply_parent_uri`: Parent post URI (if in thread)
- `reply_root_uri`: Root post URI (if in thread)
- `embeddings`: Map of exported model names to base85-encoded embeddings (if available)
- `perspective_scores`, `perspective_scored_at`: Raw Perspective attribute scores, and when they were made
- `constructive_scores`, `constructive_model_id`, `constructive_scored_at`: The same from the DiD model
- `combined_perspective_score`, `combined_perspective_score_metadata`: The score used for ranking, and which model it came from
- `language`: Language ingest detected (ISO 639-1, or `und`)

The score and language columns are optional, and empty for replies. See the
[megastream_ingest README](../megastream_ingest/README.md#environment-variables) for what they mean.

The media flags preserve both `true` and `false`; a flag absent from the ES document
exports as `false`. These columns are included in newly generated local and GCS
files. Existing Parquet files are not rewritten and may lack these columns, so
readers using the flags across historical files must handle the older schema.

**Likes** (`bsky_likes_*.parquet`):

- `did`: DID of the account that liked
- `subject_uri`: AT-URI of the liked post
- `inserted_at`: Timestamp when indexed in Elasticsearch
- `record_created_at`: Like creation timestamp

**Hashtags** (`bsky_hashtags_*.parquet`):

- `hashtag`: The hashtag
- `hour`: The hour counted
- `count`: Uses in that hour

**Inferences** (`bsky_inferences_*.parquet`):
- `at_uri`: AT-URI of the post
- `indexed_at`: Timestamp when the inference was indexed
- `inferences`: Raw JSON string containing all inference data (sentiment, toxicity, topic, etc.)

## Features

- **Pagination**: Uses Elasticsearch search_after for efficient pagination
- **Graceful shutdown**: Handles SIGTERM/SIGINT to write remaining records
- **Configurable batch sizes**: Separate control of fetch size and file size
- **Dry-run mode**: Preview export without writing files
- **Progress logging**: Real-time progress updates

## Building

`main.go` must stay the command's only file, because the deploy script copies nothing
else ([#593](https://github.com/greenearth-social/ingex/issues/593)).

```bash
# From the ingest directory
go build -o bin/extract ./cmd/extract
```

## Testing

Run in dry-run mode to test without writing files:

```bash
GE_EXTRACT_FETCH_SIZE=10 ./bin/extract --dry-run --window-size-min 60 --output-path ./test_output
```
