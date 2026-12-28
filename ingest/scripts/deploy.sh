#!/bin/bash

# Green Earth Ingex - Cloud Run Source Deployment Script
# This script deploys all ingex services to Google Cloud Run using source deployment
# Source deployment uses Google Cloud buildpacks to automatically build from Go source
#
# Prerequisites: Run scripts/gcp_setup.sh first to configure the GCP environment

set -e

# Configuration
GE_GCP_PROJECT_ID="${GE_GCP_PROJECT_ID:-greenearth-471522}"
GE_GCP_REGION="${GE_GCP_REGION:-us-east1}"
GE_ENVIRONMENT="${GE_ENVIRONMENT:-stage}"  # you can override with --environment

# Non-secret configuration
GE_AWS_S3_BUCKET="${GE_AWS_S3_BUCKET:-graze-mega-02}"
GE_AWS_S3_PREFIX="${GE_AWS_S3_PREFIX:-mega/}"

# Service configuration
GE_JETSTREAM_INSTANCES="${GE_JETSTREAM_INSTANCES:-1}"
GE_MEGASTREAM_INSTANCES="${GE_MEGASTREAM_INSTANCES:-1}"

# Short git SHA of the deployed code, resolved by require_clean_worktree().
# Stamped onto every Cloud Run service/job (env var + git-sha label) so we can
# identify exactly what code is live.
GIT_SHA=""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

log_build() {
    echo -e "${BLUE}[BUILD]${NC} $1"
}

# Announce deploys and rollbacks in Discord #oncall so two people don't change
# the same service at once (greenearth-social/internal-tools#98). Posts with the oncall bot's own token
# and channel secrets, which live in the main project whatever --project-id
# says. Strictly best-effort: a failure here warns and never stops the deploy.
# GE_DEPLOY_NOTIFY=false turns it off.
DEPLOY_NOTIFY_SECRETS_PROJECT="greenearth-471522"
DEPLOY_NOTIFY_TOKEN=""
DEPLOY_NOTIFY_CHANNEL=""
DEPLOY_NOTIFY_SUBJECT=""
DEPLOY_NOTIFY_WHO=""
DEPLOY_NOTIFY_STARTED_AT=0

_deploy_notify_post() {
    local content="$1"
    content=${content//\\/\\\\}
    content=${content//\"/\\\"}
    if ! curl -fsS -o /dev/null --max-time 10 -X POST \
        -H "Authorization: $DEPLOY_NOTIFY_TOKEN" \
        -H "Content-Type: application/json" \
        -d "{\"content\":\"$content\",\"allowed_mentions\":{\"parse\":[]}}" \
        "https://discord.com/api/v10/channels/$DEPLOY_NOTIFY_CHANNEL/messages"; then
        log_warn "Could not post the deploy notification to Discord #oncall."
    fi
}

# Usage: deploy_notify_start ENVIRONMENT TARGET [KIND] [DETAIL]
# TARGET says what is changing, e.g. "api" or "ingex ingest (jetstream only)".
# KIND is "deploy" (the default) or "rollback". DETAIL defaults to the checkout's
# git sha and branch. Call once the script is about to change something; it also
# arms an EXIT trap that reports how it ended.
deploy_notify_start() {
    local environment="$1" target="$2" kind="${3:-deploy}" detail="${4:-}"
    if [ "${GE_DEPLOY_NOTIFY:-true}" = false ] || [ "$environment" = local ]; then
        return 0
    fi

    if ! DEPLOY_NOTIFY_TOKEN=$(gcloud secrets versions access latest \
            --secret=discord-oncall-bot-token \
            --project="$DEPLOY_NOTIFY_SECRETS_PROJECT" 2>/dev/null) \
        || ! DEPLOY_NOTIFY_CHANNEL=$(gcloud secrets versions access latest \
            --secret=discord-oncall-channel-id \
            --project="$DEPLOY_NOTIFY_SECRETS_PROJECT" 2>/dev/null); then
        DEPLOY_NOTIFY_TOKEN=""
        log_warn "Could not read the Discord #oncall secrets; not announcing this $kind."
        return 0
    fi

    local name account sha branch
    name=$(git config user.name 2>/dev/null) || name="${USER:-someone}"
    account=$(gcloud config get-value account 2>/dev/null) || account=""
    if [ -z "$detail" ]; then
        sha=$(git rev-parse --short=7 HEAD 2>/dev/null) || sha="unknown"
        branch=$(git rev-parse --abbrev-ref HEAD 2>/dev/null) || branch="unknown"
        detail="\`$sha\` on \`$branch\`"
    fi

    DEPLOY_NOTIFY_SUBJECT="**$target** · **$environment** $kind"
    DEPLOY_NOTIFY_WHO="$name"
    DEPLOY_NOTIFY_STARTED_AT=$(date +%s)
    trap deploy_notify_finish EXIT
    # A signal would otherwise reach the EXIT trap with the status of whatever
    # command happened to run last, and an interrupted deploy would read as done.
    trap 'exit 130' INT
    trap 'exit 143' TERM

    local icon="🚀"
    if [ "$kind" = rollback ]; then
        icon="⏪"
    fi
    _deploy_notify_post "$icon $DEPLOY_NOTIFY_SUBJECT started: $detail — by $name${account:+ ($account)}"
}

# EXIT trap armed by deploy_notify_start. A function that sets its own EXIT
# trap must call this first in it, so it still sees the script's exit status.
deploy_notify_finish() {
    local status=$?
    if [ -z "$DEPLOY_NOTIFY_TOKEN" ]; then
        return 0
    fi

    local elapsed=$(( $(date +%s) - DEPLOY_NOTIFY_STARTED_AT ))
    local took="$((elapsed / 60))m$((elapsed % 60))s"
    local outcome
    case "$status" in
        0) outcome="✅ $DEPLOY_NOTIFY_SUBJECT finished after $took" ;;
        130|143) outcome="⚠️ $DEPLOY_NOTIFY_SUBJECT was interrupted after $took" ;;
        *) outcome="❌ $DEPLOY_NOTIFY_SUBJECT failed after $took (exit $status)" ;;
    esac
    _deploy_notify_post "$outcome — by $DEPLOY_NOTIFY_WHO"
    DEPLOY_NOTIFY_TOKEN=""
}

# Trims a service's revision history. This is also the rollback window: only the
# revisions kept here can be rolled back to with scripts/rollback.sh.
#
# Services only. Cloud Run jobs have no revisions — `gcloud run jobs revisions`
# is not a command, so the job branch this function used to carry never did
# anything (its errors were swallowed). A job's deployment history lives in its
# executions instead, each of which snapshots the image digest and git sha it
# ran with; see scripts/rollback.sh.
cleanup_old_revisions() {
    local service_name="$1"
    local max_revisions=10

    log_info "Cleaning up old revisions..."

    local all_revisions=$(gcloud run revisions list \
        --service="$service_name" \
        --region="$GE_GCP_REGION" \
        --format="value(name)" \
        --sort-by="~metadata.creationTimestamp" 2>/dev/null || true)

    if [ -n "$all_revisions" ]; then
        local revision_count=$(echo "$all_revisions" | wc -l | tr -d ' ')
        if [ "$revision_count" -gt "$max_revisions" ]; then
            log_info "Found $revision_count revisions, keeping the $max_revisions most recent"
            echo "$all_revisions" | tail -n +$((max_revisions + 1)) | while read -r revision; do
                log_info "Deleting old revision: $revision"
                gcloud run revisions delete "$revision" \
                    --region="$GE_GCP_REGION" \
                    --quiet 2>/dev/null || log_warn "Failed to delete $revision"
            done
        fi
    fi
}

# A rollback (scripts/rollback.sh) pins traffic to a named revision, which takes
# LATEST out of the traffic split — after that, deploying would create a
# perfectly healthy revision that serves nothing. Resetting to LATEST here makes
# "deploy the fix" the way out of a rolled-back state, with no extra step to
# remember. On a normal deploy this is a no-op. It runs only after the deploy
# succeeded, so a failed build leaves traffic where the rollback put it.
#
# Services only: rolling a job back rewrites its single mutable template, which
# the next `gcloud run jobs deploy` replaces outright.
reset_traffic_to_latest() {
    local service_name="$1"

    log_info "Pointing traffic at the latest revision..."

    if ! gcloud run services update-traffic "$service_name" \
        --region="$GE_GCP_REGION" \
        --project="$GE_GCP_PROJECT_ID" \
        --to-latest \
        --quiet > /dev/null; then
        log_error "Deployed successfully, but could not point traffic at the new revision."
        log_error "The previous revision is still serving. Retry with:"
        log_error "  gcloud run services update-traffic $service_name --region=$GE_GCP_REGION --to-latest"
        exit 1
    fi
}

require_clean_worktree() {
    log_info "Verifying git working tree is clean..."

    if ! git rev-parse --git-dir > /dev/null 2>&1; then
        log_error "Not inside a git repository — cannot verify the deployed code."
        log_error "Run deploy.sh from a checkout of the ingex repo."
        exit 1
    fi

    # Refuse to deploy with uncommitted changes so the stamped git sha always
    # matches the code that ships. Deploying an unpushed branch is fine — only a
    # dirty tree is rejected.
    if [ -n "$(git status --porcelain)" ]; then
        log_error "Working tree has uncommitted changes. Commit or stash them before deploying"
        log_error "so the deployed git sha reflects the running code."
        git status --short
        exit 1
    fi

    GIT_SHA="$(git rev-parse --short HEAD)"
    log_info "Deploying git sha: $GIT_SHA ($(git rev-parse --abbrev-ref HEAD))"
}

validate_config() {
    log_info "Validating configuration..."

    if [ "$GE_GCP_PROJECT_ID" = "your-project-id" ]; then
        log_error "Please set GE_GCP_PROJECT_ID environment variable or use --project-id"
        exit 1
    fi

    # Set gcloud project
    gcloud config set project "$GE_GCP_PROJECT_ID"

    log_info "Configuration validation complete."
}

configure_kubectl() {
    log_info "Configuring kubectl context for $GE_ENVIRONMENT environment..."

    local cluster_name="greenearth-${GE_ENVIRONMENT}-cluster"

    if ! gcloud container clusters get-credentials "$cluster_name" \
        --location="$GE_GCP_REGION" \
        --project="$GE_GCP_PROJECT_ID" 2>/dev/null; then
        log_warn "Could not configure kubectl for cluster $cluster_name"
        log_warn "If you need to auto-detect Elasticsearch URL, set GE_ELASTICSEARCH_URL manually"
        return 1
    fi

    log_info "kubectl configured for cluster: $cluster_name"
    return 0
}

get_elasticsearch_internal_lb_ip() {
    log_info "Getting Elasticsearch internal load balancer IP..."

    # Skip if already set via environment variable
    if [ -n "$GE_ELASTICSEARCH_URL" ] && [ "$GE_ELASTICSEARCH_URL" != "INTERNAL_LB_PLACEHOLDER" ]; then
        log_info "Using provided GE_ELASTICSEARCH_URL: $GE_ELASTICSEARCH_URL"
        return 0
    fi

    # Try to get the internal load balancer IP from the Kubernetes service
    # This assumes the load balancer has been deployed and has an assigned IP
    if command -v kubectl &> /dev/null; then
        local lb_ip
        lb_ip=$(kubectl get service greenearth-es-internal-lb -n "greenearth-$GE_ENVIRONMENT" -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || echo "")

        if [ -n "$lb_ip" ] && [ "$lb_ip" != "null" ]; then
            # Use the internal load balancer IP but note that certificate verification
            # may fail since the cert doesn't include this IP in SANs
            GE_ELASTICSEARCH_URL="https://$lb_ip:9200"
            log_info "Using internal load balancer IP: $GE_ELASTICSEARCH_URL"
            log_warn "Note: Certificate verification may fail for IP-based connections"
            log_warn "Services should be configured to skip certificate verification for internal LB"
        else
            log_warn "Could not get internal load balancer IP"
            log_warn "Make sure the Elasticsearch cluster is deployed with internal load balancer"
            log_error "Please deploy Elasticsearch cluster first or set GE_ELASTICSEARCH_URL manually"
            exit 1
        fi
    else
        log_error "kubectl not available - cannot determine Elasticsearch internal load balancer IP"
        log_error "Please install kubectl or set GE_ELASTICSEARCH_URL manually"
        exit 1
    fi
}

# Final assertion on the resolved Elasticsearch URL, run once after
# get_elasticsearch_internal_lb_ip and before anything is deployed.
#
# Every deploy bakes this value into --set-env-vars, and an empty one is not
# inert: the Go client falls back to 127.0.0.1:9200, so each container starts,
# fails to dial, and exits 1. That is how the extract job silently stopped
# producing parquet for six days in August 2026 — the scheduled job ran on time
# and failed every time. Checking the resolved value here catches it regardless
# of which path above produced it, including a caller that exports a blank
# GE_ELASTICSEARCH_URL into the environment.
require_elasticsearch_url() {
    log_info "Verifying resolved Elasticsearch URL..."

    # Strip whitespace so an all-spaces value is treated as empty rather than
    # sailing through the -z check and deploying as blank.
    local url
    url=$(echo "$GE_ELASTICSEARCH_URL" | tr -d '[:space:]')

    if [ -z "$url" ]; then
        log_error "GE_ELASTICSEARCH_URL resolved to an empty value."
        log_error "Deploying this would set an empty env var on every service and job;"
        log_error "each container would fall back to 127.0.0.1:9200 and exit 1 on startup."
        log_error "Set GE_ELASTICSEARCH_URL explicitly, or make sure the internal LB is"
        log_error "reachable: kubectl get service greenearth-es-internal-lb -n greenearth-$GE_ENVIRONMENT"
        exit 1
    fi

    if [ "$url" = "INTERNAL_LB_PLACEHOLDER" ]; then
        log_error "GE_ELASTICSEARCH_URL is still the literal placeholder INTERNAL_LB_PLACEHOLDER."
        log_error "Auto-detection did not replace it. Set GE_ELASTICSEARCH_URL manually."
        exit 1
    fi

    case "$url" in
        http://*|https://*) ;;
        *)
            log_error "GE_ELASTICSEARCH_URL is not an http(s) URL: $url"
            log_error "Expected something like https://10.142.0.81:9200"
            exit 1
            ;;
    esac

    # Cloud Run containers have no Elasticsearch on loopback. A localhost URL
    # here is the same failure as an empty one, just spelled out.
    case "$url" in
        *//localhost:*|*//127.0.0.1:*|*//[::1]:*)
            log_error "GE_ELASTICSEARCH_URL points at loopback: $url"
            log_error "Cloud Run services cannot reach Elasticsearch on localhost."
            log_error "Use the internal load balancer address for $GE_ENVIRONMENT."
            exit 1
            ;;
    esac

    log_info "Elasticsearch URL verified: $GE_ELASTICSEARCH_URL"
}

verify_vpc_connector() {
    log_info "Verifying VPC connector exists..."

    CONNECTOR_NAME="ingex-vpc-connector-$GE_ENVIRONMENT"

    if ! gcloud compute networks vpc-access connectors describe "$CONNECTOR_NAME" --region="$GE_GCP_REGION" > /dev/null 2>&1; then
        log_error "VPC connector '$CONNECTOR_NAME' does not exist"
        log_error "Please run gcp_setup.sh first to create the VPC connector"
        log_error "Command: cd ingest && ./scripts/gcp_setup.sh"
        exit 1
    fi

    # Check connector status
    local connector_status=$(gcloud compute networks vpc-access connectors describe "$CONNECTOR_NAME" --region="$GE_GCP_REGION" --format="value(state)" 2>/dev/null || echo "UNKNOWN")

    if [ "$connector_status" != "READY" ]; then
        log_warn "VPC connector '$CONNECTOR_NAME' is not ready (status: $connector_status)"
        log_warn "This may cause deployment to fail. Wait a few minutes and try again."
        log_warn "You can check status with: gcloud compute networks vpc-access connectors describe $CONNECTOR_NAME --region=$GE_GCP_REGION"
    else
        log_info "VPC connector '$CONNECTOR_NAME' is ready"
    fi
}

deploy_jetstream_service() {
    log_info "Deploying jetstream-ingest service from source..."

    # Determine secret names based on environment
    # Stage uses no suffix for backwards compatibility, prod uses -prod suffix
    local es_api_key_secret="elasticsearch-api-key"
    if [ "$GE_ENVIRONMENT" = "prod" ]; then
        es_api_key_secret="elasticsearch-api-key-prod"
    fi

    # Set max-rewind based on environment
    # Stage: 15 minutes (prevent disk overflow on restart)
    # Prod: 0 (unlimited rewind for data integrity)
    local max_rewind
    if [ "$GE_ENVIRONMENT" = "stage" ]; then
        max_rewind=15
    else
        max_rewind=0
    fi

    gcloud run deploy "jetstream-ingest-$GE_ENVIRONMENT" \
        --source=. \
        --region="$GE_GCP_REGION" \
        --service-account="ingex-runner-$GE_ENVIRONMENT@$GE_GCP_PROJECT_ID.iam.gserviceaccount.com" \
        --vpc-connector="ingex-vpc-connector-$GE_ENVIRONMENT" \
        --vpc-egress=private-ranges-only \
        --set-build-env-vars="GOOGLE_BUILDABLE=./cmd/jetstream_ingest,GOOGLE_RUNTIME_VERSION=1.27.3" \
        --set-env-vars="GE_JETSTREAM_URL=wss://jetstream2.us-east.bsky.network/subscribe" \
        --set-env-vars="GE_LOGGING_ENABLED=true" \
        --set-env-vars="GE_GIT_SHA=$GIT_SHA" \
        --set-env-vars="GE_JETSTREAM_STATE_FILE=gs://$GE_GCP_PROJECT_ID-ingex-state-$GE_ENVIRONMENT/jetstream_state.json" \
        --set-env-vars="GE_FIRESTORE_PROJECT=$GE_GCP_PROJECT_ID" \
        --set-env-vars="GE_FIRESTORE_DATABASE=greenearth-$GE_ENVIRONMENT" \
        --set-env-vars="GE_ELASTICSEARCH_URL=$GE_ELASTICSEARCH_URL" \
        --set-env-vars="GE_ELASTICSEARCH_TLS_SKIP_VERIFY=true" \
        --set-env-vars="GE_METRIC_EXPORT_INTERVAL_SEC=60" \
        --set-env-vars="GE_ENVIRONMENT=$GE_ENVIRONMENT" \
        --set-env-vars="GE_GCP_PROJECT_ID=$GE_GCP_PROJECT_ID" \
        --set-env-vars="GE_GCP_REGION=$GE_GCP_REGION" \
        --set-env-vars="GE_BLOCKLIST_DESTINATION=gs://$GE_GCP_PROJECT_ID-ingex-blocklist-$GE_ENVIRONMENT" \
        --set-env-vars="GE_LIKE_RATE_LIMIT_PER_HOUR=600" \
        --set-env-vars="GE_INDEX_PERIOD=$GE_INDEX_PERIOD" \
        --set-secrets="GE_ELASTICSEARCH_API_KEY=$es_api_key_secret:latest" \
        --labels="git-sha=$GIT_SHA" \
        --scaling="$GE_JETSTREAM_INSTANCES" \
        --cpu=1 \
        --memory=512Mi \
        --timeout=3600 \
        --concurrency=1000 \
        --no-cpu-throttling \
        --allow-unauthenticated \
        --args="--max-rewind,$max_rewind"

    reset_traffic_to_latest "jetstream-ingest-$GE_ENVIRONMENT"
    cleanup_old_revisions "jetstream-ingest-$GE_ENVIRONMENT"
}

deploy_megastream_service() {
    log_info "Deploying megastream-ingest service from source..."

    # Determine secret names based on environment
    # Stage uses no suffix for backwards compatibility, prod uses -prod suffix
    local es_api_key_secret="elasticsearch-api-key"
    local aws_access_key_secret="aws-s3-access-key"
    local aws_secret_key_secret="aws-s3-secret-key"
    if [ "$GE_ENVIRONMENT" = "prod" ]; then
        es_api_key_secret="elasticsearch-api-key-prod"
        aws_access_key_secret="aws-s3-access-key-prod"
        aws_secret_key_secret="aws-s3-secret-key-prod"
    fi

    # Inference service for post-tower embeddings (secrets managed by the
    # inference-service repo). NOTE: the ge_post_embedding dense_vector mapping
    # must be deployed to the posts index (index/deploy.sh <env> --ctypes schema)
    # before this service writes the field, or ES will dynamically map it as a
    # plain float field that cannot serve kNN queries.
    local inference_api_key_secret="inference-api-key-$GE_ENVIRONMENT"
    local inference_base_url="https://inference-stage.greenearth.social"
    if [ "$GE_ENVIRONMENT" = "prod" ]; then
        inference_base_url="https://inference.greenearth.social"
    fi
    inference_base_url="${GE_INFERENCE_BASE_URL:-$inference_base_url}"

    # Perspective API scoring of posts at ingest (api#368). The secret is the
    # same one the api uses; the ingex runner service account needs
    # secretAccessor on it (granted by gcp_setup.sh).
    #
    # GE_PERSPECTIVE_QPS is this service's slice of a 36 000 QPM (600 QPS)
    # quota shared with the api's serving path and with offline scoring jobs,
    # so raising it takes budget away from them. GE_PERSPECTIVE_ON_QUOTA=wait
    # throttles ingest to stay
    # inside that slice; set it to "skip" to index posts unscored instead, and
    # recover them later with cmd/backfill_perspective. Watch
    # perspective.rate_limit.skipped_count to know when that is owed.
    #
    # The limiter's bucket carries a batch-sized burst (perspectiveBurst, 512)
    # on top of the refill rate. A token bucket admits B + R*60 in a minute, so
    # prod's slice is 250*60 + 512 = 15 512 and stage's is 15*60 + 512 = 1 412.
    # Both come out of the one pool -- stage and prod deploy into the same GCP
    # project and Perspective quota is per project. The full split, with the
    # headroom it leaves for offline jobs, is in the PerspectiveQPS comment in
    # internal/common/config.go; changing either number means redoing it.
    #
    # Stage keeps a much lower rate: its sustained draw is ~2 QPS, the burst is
    # what makes its batches prompt, and a low ceiling still bounds a runaway.
    local perspective_api_key_secret="perspective-api-key-$GE_ENVIRONMENT"
    local perspective_qps_default=250
    if [ "$GE_ENVIRONMENT" = "stage" ]; then
        perspective_qps_default=15
    fi
    local perspective_qps="${GE_PERSPECTIVE_QPS:-$perspective_qps_default}"
    local perspective_on_quota="${GE_PERSPECTIVE_ON_QUOTA:-wait}"

    # DiD scoring of posts at ingest (ingex#579). The account's 200 texts/s are
    # shared by prod and stage ingest, the api and backfills; the split is in
    # the DiD comment in internal/common/config.go. Stage samples a tenth of the
    # stream, but its posts arrive in batches of up to ~280 that must be scored
    # within the ~15s scoring budget; at 10/s the ends of those went unscored.
    local did_api_key_secret="did-api-key-$GE_ENVIRONMENT"
    local did_tps_default=150
    if [ "$GE_ENVIRONMENT" = "stage" ]; then
        did_tps_default=20
    fi
    local did_tps="${GE_DID_TPS:-$did_tps_default}"

    # GOMEMLIMIT makes the Go GC work harder as the heap nears the container
    # limit instead of letting it grow until Cloud Run OOM-kills the instance.
    # ~80% of the limit leaves headroom for memory GOMEMLIMIT can't see: the
    # spool file being processed (Cloud Run's temp dir is in memory) and
    # SQLite's own allocations.
    #
    # 2Gi since spool files grew 2-5x on 2026-11-30 (6k -> up to 32k rows,
    # ~4 KB/row) and 1Gi OOM-looped on the largest. The "Memory:" log lines
    # show which share is growing. Another 2Gi for the language detection models
    # (internal/language): 800 MB in use, 1.8 GB while they load. This is the
    # most Cloud Run allows with one CPU.
    local memory_mib=4096
    local gomemlimit_mib=$((memory_mib * 8 / 10))

    # Set max-rewind based on environment
    # Stage: 15 minutes (prevent disk overflow on restart)
    # Prod: 0 (unlimited rewind for data integrity)
    local max_rewind
    if [ "$GE_ENVIRONMENT" = "stage" ]; then
        max_rewind=15
    else
        max_rewind=0
    fi

    gcloud run deploy "megastream-ingest-$GE_ENVIRONMENT" \
        --source=. \
        --region="$GE_GCP_REGION" \
        --service-account="ingex-runner-$GE_ENVIRONMENT@$GE_GCP_PROJECT_ID.iam.gserviceaccount.com" \
        --vpc-connector="ingex-vpc-connector-$GE_ENVIRONMENT" \
        --vpc-egress=private-ranges-only \
        --set-build-env-vars="GOOGLE_BUILDABLE=./cmd/megastream_ingest,GOOGLE_RUNTIME_VERSION=1.27.3" \
        --set-env-vars="GE_LOGGING_ENABLED=true" \
        --set-env-vars="GE_GIT_SHA=$GIT_SHA" \
        --set-env-vars="GE_SPOOL_INTERVAL_SEC=60" \
        --set-env-vars="GE_AWS_REGION=us-east-1" \
        --set-env-vars="GE_MEGASTREAM_STATE_FILE=gs://$GE_GCP_PROJECT_ID-ingex-state-$GE_ENVIRONMENT/megastream_state.json" \
        --set-env-vars="GE_ELASTICSEARCH_URL=$GE_ELASTICSEARCH_URL" \
        --set-env-vars="GE_ELASTICSEARCH_TLS_SKIP_VERIFY=true" \
        --set-env-vars="GE_METRIC_EXPORT_INTERVAL_SEC=60" \
        --set-env-vars="GE_ENVIRONMENT=$GE_ENVIRONMENT" \
        --set-env-vars="GE_GCP_PROJECT_ID=$GE_GCP_PROJECT_ID" \
        --set-env-vars="GE_GCP_REGION=$GE_GCP_REGION" \
        --set-env-vars="GE_AWS_S3_BUCKET=$GE_AWS_S3_BUCKET" \
        --set-env-vars="GE_AWS_S3_PREFIX=$GE_AWS_S3_PREFIX" \
        --set-env-vars="GE_INDEX_PERIOD=$GE_INDEX_PERIOD" \
        --set-env-vars="GE_INFERENCE_BASE_URL=$inference_base_url" \
        --set-env-vars="GE_PERSPECTIVE_QPS=$perspective_qps" \
        --set-env-vars="GE_PERSPECTIVE_ON_QUOTA=$perspective_on_quota" \
        --set-env-vars="GE_DID_TPS=$did_tps" \
        --set-env-vars="GOMEMLIMIT=${gomemlimit_mib}MiB" \
        --set-secrets="GE_ELASTICSEARCH_API_KEY=$es_api_key_secret:latest,GE_AWS_S3_ACCESS_KEY=$aws_access_key_secret:latest,GE_AWS_S3_SECRET_KEY=$aws_secret_key_secret:latest,GE_INFERENCE_API_KEY=$inference_api_key_secret:latest,GE_PERSPECTIVE_API_KEY=$perspective_api_key_secret:latest,GE_DID_API_KEY=$did_api_key_secret:latest" \
        --labels="git-sha=$GIT_SHA" \
        --scaling="$GE_MEGASTREAM_INSTANCES" \
        --cpu=1 \
        --memory="${memory_mib}Mi" \
        --timeout=3600 \
        --concurrency=1000 \
        --no-cpu-throttling \
        --allow-unauthenticated \
        --args="--source,s3,--mode,spool,--max-rewind,$max_rewind"

    reset_traffic_to_latest "megastream-ingest-$GE_ENVIRONMENT"
    cleanup_old_revisions "megastream-ingest-$GE_ENVIRONMENT"
}

deploy_expiry_job() {
    log_info "Deploying elasticsearch-expiry job from source..."

    # Determine secret names based on environment
    # Stage uses no suffix for backwards compatibility, prod uses -prod suffix
    local es_api_key_secret="elasticsearch-api-key"
    if [ "$GE_ENVIRONMENT" = "prod" ]; then
        es_api_key_secret="elasticsearch-api-key-prod"
    fi

    # Set retention hours based on environment
    # Stage: 2 hours (aggressive cleanup for limited 8-hour capacity)
    # Prod: 720 hours = 30 days (standard retention)
    local retention_hours
    local hashtag_retention_hours
    if [ "$GE_ENVIRONMENT" = "stage" ]; then
        retention_hours=2
        hashtag_retention_hours=72  # 3 days
        log_info "Stage environment: Using 2-hour retention period, 3-day hashtag retention"
    else
        retention_hours=720
        hashtag_retention_hours=1440  # 60 days
        log_info "Production environment: Using 720-hour (30-day) retention period, 60-day hashtag retention"
    fi

    # Create a temporary directory structure for buildpacks
    # Buildpacks expect a go.mod at the root with the main package
    log_info "Preparing source directory for buildpack..."

    local temp_dir=$(mktemp -d)
    # This replaces the deploy notification's EXIT trap, so chain it.
    trap "deploy_notify_finish; rm -rf $temp_dir" EXIT

    # Copy the necessary files for building just this binary
    cp go.mod go.sum "$temp_dir/"
    cp -r internal "$temp_dir/"
    mkdir -p "$temp_dir/cmd/elasticsearch_expiry"
    cp cmd/elasticsearch_expiry/main.go "$temp_dir/cmd/elasticsearch_expiry/"

    # Create a simple main.go at the root that imports the cmd package
    cat > "$temp_dir/main.go" << 'EOF'
package main

import "github.com/greenearth/ingest/cmd/elasticsearch_expiry"

func main() {
    // This file exists to make buildpacks happy
    // The actual main is in cmd/elasticsearch_expiry
}
EOF

    # Replace the main.go with a redirect
    cat > "$temp_dir/main.go" << 'EOF'
// Build tag to use the cmd/elasticsearch_expiry as main
package main

import (
    _ "github.com/greenearth/ingest/cmd/elasticsearch_expiry"
)
EOF

    # Actually, simpler: just copy the main.go content to root
    cp cmd/elasticsearch_expiry/main.go "$temp_dir/"

    log_info "Deploying elasticsearch-expiry job with buildpacks..."

    gcloud run jobs deploy "elasticsearch-expiry-$GE_ENVIRONMENT" \
        --source="$temp_dir" \
        --region="$GE_GCP_REGION" \
        --service-account="ingex-runner-$GE_ENVIRONMENT@$GE_GCP_PROJECT_ID.iam.gserviceaccount.com" \
        --vpc-connector="ingex-vpc-connector-$GE_ENVIRONMENT" \
        --vpc-egress=private-ranges-only \
        --set-env-vars="GE_ELASTICSEARCH_URL=$GE_ELASTICSEARCH_URL" \
        --set-env-vars="GE_ELASTICSEARCH_TLS_SKIP_VERIFY=true" \
        --set-secrets="GE_ELASTICSEARCH_API_KEY=$es_api_key_secret:latest" \
        --set-env-vars="GE_LOGGING_ENABLED=true" \
        --set-env-vars="GE_GIT_SHA=$GIT_SHA" \
        --set-env-vars="GE_GCP_PROJECT_ID=$GE_GCP_PROJECT_ID" \
        --set-env-vars="GE_ENVIRONMENT=$GE_ENVIRONMENT" \
        --set-env-vars="GE_GCP_REGION=$GE_GCP_REGION" \
        --set-env-vars="GE_METRIC_EXPORT_INTERVAL_SEC=60" \
        --labels="git-sha=$GIT_SHA" \
        --cpu=1 \
        --memory=512Mi \
        --task-timeout=3600 \
        --args="--retention-hours,$retention_hours,--hashtag-retention-hours,$hashtag_retention_hours"

}

deploy_extract_job() {
    log_info "Deploying extract job from source..."

    # Determine secret names based on environment
    # Stage uses no suffix for backwards compatibility, prod uses -prod suffix
    local es_api_key_secret="elasticsearch-api-key"
    if [ "$GE_ENVIRONMENT" = "prod" ]; then
        es_api_key_secret="elasticsearch-api-key-prod"
    fi

    # Set extraction parameters based on environment
    local max_records
    local window_minutes
    local destination_bucket

    max_records=1000000      # 1M records
    window_minutes=33       # ~1/2 hour
    log_info "$GE_ENVIRONMENT environment: 1M max records, approx. 30 min window, indices: posts,likes,hashtags,replies"
    destination_bucket="$GE_GCP_PROJECT_ID-ingex-extract-$GE_ENVIRONMENT"

    # Prepare source directory (similar to expiry job)
    local temp_dir=$(mktemp -d)
    # This replaces the deploy notification's EXIT trap, so chain it.
    trap "deploy_notify_finish; rm -rf $temp_dir" EXIT

    cp go.mod go.sum "$temp_dir/"
    cp -r internal "$temp_dir/"
    mkdir -p "$temp_dir/cmd/extract"
    cp cmd/extract/main.go "$temp_dir/cmd/extract/"
    cp cmd/extract/main.go "$temp_dir/"

    log_info "Deploying extract job with buildpacks..."

    gcloud run jobs deploy "extract-$GE_ENVIRONMENT" \
        --source="$temp_dir" \
        --region="$GE_GCP_REGION" \
        --service-account="ingex-runner-$GE_ENVIRONMENT@$GE_GCP_PROJECT_ID.iam.gserviceaccount.com" \
        --vpc-connector="ingex-vpc-connector-$GE_ENVIRONMENT" \
        --vpc-egress=private-ranges-only \
        --set-env-vars="GE_ELASTICSEARCH_URL=$GE_ELASTICSEARCH_URL" \
        --set-env-vars="GE_ELASTICSEARCH_TLS_SKIP_VERIFY=true" \
        --set-secrets="GE_ELASTICSEARCH_API_KEY=$es_api_key_secret:latest" \
        --set-env-vars="GE_LOGGING_ENABLED=true" \
        --set-env-vars="GE_GIT_SHA=$GIT_SHA" \
        --set-env-vars="^|^GE_EXTRACT_INDICES=posts,likes,hashtags,replies" \
        --set-env-vars="GE_PARQUET_DESTINATION=gs://$destination_bucket" \
        --set-env-vars="GE_PARQUET_MAX_RECORDS=$max_records" \
        --set-env-vars="GE_GCP_PROJECT_ID=$GE_GCP_PROJECT_ID" \
        --set-env-vars="GE_ENVIRONMENT=$GE_ENVIRONMENT" \
        --set-env-vars="GE_GCP_REGION=$GE_GCP_REGION" \
        --set-env-vars="GE_METRIC_EXPORT_INTERVAL_SEC=60" \
        --labels="git-sha=$GIT_SHA" \
        --cpu=2 \
        --memory=4Gi \
        --task-timeout=7200 \
        --args="--window-size-min,$window_minutes"

}

deploy_all_services() {
    log_info "Deploying all services to Cloud Run..."

    deploy_jetstream_service
    deploy_megastream_service
    deploy_expiry_job
    deploy_extract_job

    log_info "All services deployed successfully!"
}

show_service_status() {
    log_info "Checking service status..."

    echo
    echo "=== Cloud Run Services ==="
    gcloud run services list --region="$GE_GCP_REGION" --filter="metadata.name:(jetstream-ingest-$GE_ENVIRONMENT OR megastream-ingest-$GE_ENVIRONMENT)"

    echo
    echo "=== Cloud Run Jobs ==="
    gcloud run jobs list --region="$GE_GCP_REGION" --filter="metadata.name:(elasticsearch-expiry-$GE_ENVIRONMENT OR extract-$GE_ENVIRONMENT)"

    echo
    echo "=== Service URLs ==="
    local jetstream_url=$(gcloud run services describe "jetstream-ingest-$GE_ENVIRONMENT" --region="$GE_GCP_REGION" --format="value(status.url)" 2>/dev/null || echo "Not deployed")
    local megastream_url=$(gcloud run services describe "megastream-ingest-$GE_ENVIRONMENT" --region="$GE_GCP_REGION" --format="value(status.url)" 2>/dev/null || echo "Not deployed")

    echo "Jetstream Ingest ($GE_ENVIRONMENT): $jetstream_url"
    echo "Megastream Ingest ($GE_ENVIRONMENT): $megastream_url"
    echo

    log_info "Use 'gcloud run services logs read SERVICE_NAME --region=$GE_GCP_REGION' to view logs"
    log_info "Use 'gcloud run jobs execute elasticsearch-expiry-$GE_ENVIRONMENT --region=$GE_GCP_REGION' to manually run expiry"
    log_info "Use 'gcloud run jobs execute extract-$GE_ENVIRONMENT --region=$GE_GCP_REGION' to manually run extract"
}

main() {
    local service="${1:-all}"

    # Refuse to deploy a dirty tree and resolve GIT_SHA before anything uses it.
    require_clean_worktree

    # Derive GE_INDEX_PERIOD from GE_ENVIRONMENT after all flags have been parsed.
    # Using unconditional assignment so a stale GE_INDEX_PERIOD in the caller's
    # shell cannot override the environment-appropriate value.
    # prod → week (ISO week), stage → hour, local/default → 10min
    if [ "$GE_ENVIRONMENT" = "prod" ]; then
        GE_INDEX_PERIOD="week"
    elif [ "$GE_ENVIRONMENT" = "stage" ]; then
        GE_INDEX_PERIOD="hour"
    else
        GE_INDEX_PERIOD="10min"
    fi

    echo "=================================================="
    echo "Green Earth Ingex - Cloud Run Source Deployment"
    echo "Environment: $GE_ENVIRONMENT"
    echo "Index period: $GE_INDEX_PERIOD"
    echo "Project: $GE_GCP_PROJECT_ID"
    echo "Region: $GE_GCP_REGION"
    echo "Git SHA: $GIT_SHA"
    echo "=================================================="
    echo

    validate_config
    if [ "$service" = all ]; then
        deploy_notify_start "$GE_ENVIRONMENT" "ingex ingest (all services)"
    else
        deploy_notify_start "$GE_ENVIRONMENT" "ingex ingest ($service only)"
    fi
    verify_vpc_connector

    # Configure kubectl if needed for ES URL auto-detection
    if [ -z "$GE_ELASTICSEARCH_URL" ] || [ "$GE_ELASTICSEARCH_URL" = "INTERNAL_LB_PLACEHOLDER" ]; then
        configure_kubectl
    fi

    get_elasticsearch_internal_lb_ip
    require_elasticsearch_url

    case "$service" in
        jetstream|jetstream-ingest)
            log_info "Deploying jetstream-ingest service..."
            deploy_jetstream_service
            ;;
        megastream|megastream-ingest)
            log_info "Deploying megastream-ingest service..."
            deploy_megastream_service
            ;;
        expiry|elasticsearch-expiry)
            log_info "Deploying elasticsearch-expiry job..."
            deploy_expiry_job
            ;;
        extract|extract-job)
            log_info "Deploying extract job..."
            deploy_extract_job
            ;;
        all)
            deploy_all_services
            ;;
        *)
            log_error "Unknown service: $service"
            echo "Valid services: jetstream, megastream, expiry, extract, all"
            exit 1
            ;;
    esac

    show_service_status

    log_info "Deployment complete!"
    echo
    echo "Next steps:"
    echo "1. Check service logs to ensure they're running correctly"
    echo "2. Verify data is being ingested into Elasticsearch"
    echo "3. Use './ingestctl status' to check service status"
    echo "4. After a jetstream deploy, wait ~3 minutes, then run"
    echo "   './scripts/jetstream_health.py --environment $GE_ENVIRONMENT' (exit 0 = healthy)"
    echo
}

# Parse command line arguments
SERVICE=""
while [[ $# -gt 0 ]]; do
    case $1 in
        --project-id)
            GE_GCP_PROJECT_ID="$2"
            shift 2
            ;;
        --region)
            GE_GCP_REGION="$2"
            shift 2
            ;;
        --environment)
            GE_ENVIRONMENT="$2"
            shift 2
            ;;
        --jetstream-instances)
            GE_JETSTREAM_INSTANCES="$2"
            shift 2
            ;;
        --megastream-instances)
            GE_MEGASTREAM_INSTANCES="$2"
            shift 2
            ;;
        --help)
            echo "Usage: $0 [SERVICE] [OPTIONS]"
            echo
            echo "Services:"
            echo "  jetstream                   Deploy jetstream-ingest service only"
            echo "  megastream                  Deploy megastream-ingest service only"
            echo "  expiry                      Deploy elasticsearch-expiry job only"
            echo "  extract                     Deploy extract job only"
            echo "  all                         Deploy all services (default)"
            echo
            echo "Examples:"
            echo "  $0 jetstream                Deploy only jetstream-ingest"
            echo "  $0 megastream               Deploy only megastream-ingest"
            echo "  $0 jetstream --environment prod"
            echo "                              Deploy only jetstream-ingest to prod"
            echo "  $0                          Deploy all services"
            echo
            echo "Prerequisites:"
            echo "  Run scripts/gcp_setup.sh first to configure the GCP environment"
            echo "  Deploy Elasticsearch cluster (../index/deploy.sh) to get internal load balancer IP"
            echo
            echo "Options:"
            echo "  --project-id ID              GCP project ID"
            echo "  --region REGION             GCP region (default: us-east1)"
            echo "  --environment ENV           Environment name (default: stage)"
            echo "  --jetstream-instances N     Number of instances for jetstream (default: 1)"
            echo "  --megastream-instances N    Number of instances for megastream (default: 1)"
            echo "  --help                      Show this help message"
            echo
            echo "Environment variables:"
            echo "  GE_GCP_PROJECT_ID              GCP project ID"
            echo "  GE_GCP_REGION                  GCP region"
            echo "  GE_ENVIRONMENT                 Environment name"
            echo "  GE_JETSTREAM_INSTANCES         Number of jetstream instances (default: 1)"
            echo "  GE_MEGASTREAM_INSTANCES        Number of megastream instances (default: 1)"
            echo "  GE_ELASTICSEARCH_URL           Elasticsearch URL (auto-detect internal LB)"
            echo "  GE_AWS_S3_BUCKET               S3 bucket name (default: graze-mega-02)"
            echo "  GE_AWS_S3_PREFIX               S3 prefix (default: mega/)"
            echo
            exit 0
            ;;
        jetstream|jetstream-ingest|megastream|megastream-ingest|expiry|elasticsearch-expiry|extract|extract-job|all)
            # The service may appear anywhere among the options. Stopping the
            # loop here used to drop every option after it, so
            # `deploy.sh jetstream --environment prod` deployed to stage.
            if [ -n "$SERVICE" ]; then
                log_error "Only one service may be given (got '$SERVICE' and '$1')"
                exit 1
            fi
            SERVICE="$1"
            shift
            ;;
        *)
            log_error "Unknown option: $1"
            echo "Use --help for usage information."
            exit 1
            ;;
    esac
done

main "${SERVICE:-all}"
