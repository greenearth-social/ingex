package perspective

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"time"

	"github.com/greenearth/ingest/internal/common"
)

// DefaultHost is Google's Perspective API. GE_PERSPECTIVE_HOST overrides it,
// using the same variable name the api uses, so the devenv stub
// (internal-tools/devenv/perspective-stub) serves both without special cases.
const DefaultHost = "https://commentanalyzer.googleapis.com"

const analyzePath = "/v1alpha1/comments:analyze"

// When Perspective stops answering, for an outage or for good, the breaker
// pauses calls after this many failed attempts in a row and probes again after
// each cooldown. The count is per attempt, not per post, so that a hanging
// service opens it within one batch: at 32 concurrent requests and a 2s
// timeout, that is the first round of timeouts.
const (
	breakerThreshold = 20
	breakerCooldown  = 30 * time.Second
)

// ClientConfig configures the Perspective API client.
type ClientConfig struct {
	Host           string        // base URL; empty means DefaultHost
	APIKey         string        //nolint:gosec // G117: struct field name, not a secret value; sent as the ?key= query parameter
	Timeout        time.Duration // per-request HTTP timeout
	MaxRetries     int           // retries beyond the first attempt
	RetryBaseDelay time.Duration // base delay for exponential backoff
	MaxConnections int           // requests in flight at once; sizes the connection pool
}

// Client is an HTTP client for the Perspective API. Construct one per process
// and share it; the underlying http.Client pools up to MaxConnections
// connections, which should match the scorer's concurrency.
type Client struct {
	httpClient *http.Client
	config     ClientConfig
	breaker    *common.CircuitBreaker
	logger     *common.IngestLogger
}

// NewClient creates a Perspective API client.
func NewClient(config ClientConfig, logger *common.IngestLogger) *Client {
	if config.Host == "" {
		config.Host = DefaultHost
	}
	if config.RetryBaseDelay <= 0 {
		config.RetryBaseDelay = 200 * time.Millisecond
	}
	return &Client{
		httpClient: common.NewHTTPClient(config.Timeout, config.MaxConnections),
		config:     config,
		breaker:    common.NewCircuitBreaker("perspective", breakerThreshold, breakerCooldown, logger),
		logger:     logger,
	}
}

// Unavailable reports whether calls are paused because the API has stopped
// answering. Score returns common.ErrCircuitOpen while they are.
func (c *Client) Unavailable() bool {
	return c.breaker.IsOpen()
}

// ErrLanguageNotSupported means the API declined to score the text because its
// detected language is not supported by one or more requested attributes.
//
// This is an expected outcome, not a failure: a large share of Bluesky is not
// English. Callers record it as "attempted, unscorable" so the post is not
// re-submitted forever — the same distinction the api draws with
// PerspectiveLanguageNotSupportedError.
var ErrLanguageNotSupported = errors.New("perspective: language not supported")

type analyzeRequest struct {
	Comment             analyzeComment      `json:"comment"`
	RequestedAttributes map[string]struct{} `json:"requestedAttributes"`
	Languages           []string            `json:"languages,omitempty"`
	DoNotStore          bool                `json:"doNotStore"`
}

type analyzeComment struct {
	Text string `json:"text"`
}

type analyzeResponse struct {
	AttributeScores map[string]struct {
		SummaryScore struct {
			Value float64 `json:"value"`
		} `json:"summaryScore"`
	} `json:"attributeScores"`
}

func requestedAttributesPayload(attributes []string) map[string]struct{} {
	payload := make(map[string]struct{}, len(attributes))
	for _, name := range attributes {
		payload[name] = struct{}{}
	}
	return payload
}

// Score returns the raw attribute scores for text, keyed by the lower-cased
// attribute name (the form they are stored under in Elasticsearch).
//
// Returns ErrLanguageNotSupported for text the API declines to score.
func (c *Client) Score(ctx context.Context, text string) (map[string]float64, error) {
	return c.scoreAttributes(ctx, text, RequestedAttributes)
}

// ScoreMultilingual is Score restricted to MultilingualAttributes: the request
// to make once Score has returned ErrLanguageNotSupported. It can return
// ErrLanguageNotSupported too, for languages none of the attributes cover.
func (c *Client) ScoreMultilingual(ctx context.Context, text string) (map[string]float64, error) {
	return c.scoreAttributes(ctx, text, MultilingualAttributes)
}

func (c *Client) scoreAttributes(ctx context.Context, text string, attributes []string) (map[string]float64, error) {
	body, err := json.Marshal(analyzeRequest{
		Comment:             analyzeComment{Text: text},
		RequestedAttributes: requestedAttributesPayload(attributes),
		// Bluesky posts are public, but we have no need for Google to retain
		// them and every reason not to hand over a copy of the firehose.
		DoNotStore: true,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	start := time.Now()
	scores, err := c.doWithRetries(ctx, body, attributes)
	c.logger.Metric("perspective.score.duration_ms", float64(time.Since(start).Milliseconds()))
	return scores, err
}

func (c *Client) doWithRetries(ctx context.Context, body []byte, attributes []string) (map[string]float64, error) {
	var lastErr error
	for attempt := 0; attempt <= c.config.MaxRetries; attempt++ {
		if attempt > 0 {
			delay := c.config.RetryBaseDelay * (1 << (attempt - 1))
			jitter := time.Duration(rand.Int63n(int64(delay) + 1)) //nolint:gosec // G404: jitter does not need crypto randomness
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay + jitter):
			}
		}

		if !c.breaker.Allow() {
			return nil, common.ErrCircuitOpen
		}
		scores, retryable, err := c.doOnce(ctx, body, attributes)
		c.recordOutcome(ctx, err)
		if err == nil {
			return scores, nil
		}
		lastErr = err
		if !retryable {
			return nil, err
		}
		c.logger.Debug("Perspective request attempt %d failed (retryable): %v", attempt+1, err)
	}
	return nil, fmt.Errorf("perspective request failed after %d attempts: %w", c.config.MaxRetries+1, lastErr)
}

// recordOutcome tells the breaker how one attempt went. Declining a language is
// a normal answer, and a request cut off by our own deadline says nothing about
// the API.
func (c *Client) recordOutcome(ctx context.Context, err error) {
	switch {
	case err == nil, errors.Is(err, ErrLanguageNotSupported):
		c.breaker.Success()
	case ctx.Err() != nil:
		c.breaker.Abandon()
	default:
		c.breaker.Failure(err)
	}
}

// doOnce performs a single request for attributes. The second return value
// reports whether the failure is worth retrying.
func (c *Client) doOnce(ctx context.Context, body []byte, attributes []string) (map[string]float64, bool, error) {
	endpoint := c.config.Host + analyzePath + "?key=" + url.QueryEscape(c.config.APIKey)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, false, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req) //nolint:gosec // G704: Host comes from service configuration, not user input
	if err != nil {
		// The client's error quotes the URL, and so the API key, which must not
		// reach the logs.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return nil, ctx.Err() == nil, fmt.Errorf("perspective request failed: %w", err)
	}
	defer func() {
		_ = resp.Body.Close() // Ignore error in cleanup
	}()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusBadRequest && isLanguageNotSupported(respBody) {
			return nil, false, ErrLanguageNotSupported
		}
		// 429 is a genuine quota overrun rather than a transient fault, and
		// deliberately NOT retryable. A retry arrives during the exact window
		// the quota is contended, so it adds load where there is already too
		// much -- and with MaxRetries at 2 one post could become three requests
		// and three backoffs, extending a batch that is already short on
		// deadline. The post is left unscored for cmd/backfill_perspective
		// instead, which runs when the quota is not contended.
		//
		// Counted separately so a rise here reads as "the budget is set too
		// high", not as flaky transport.
		if resp.StatusCode == http.StatusTooManyRequests {
			c.logger.Metric("perspective.score.rate_limited_count", 1)
			return nil, false, fmt.Errorf("perspective API returned status %d: %s", resp.StatusCode, string(respBody))
		}
		return nil, resp.StatusCode >= 500, fmt.Errorf("perspective API returned status %d: %s", resp.StatusCode, string(respBody))
	}

	var parsed analyzeResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, false, fmt.Errorf("failed to decode response: %w", err)
	}

	scores := make(map[string]float64, len(attributes))
	for _, name := range attributes {
		attr, ok := parsed.AttributeScores[name]
		if !ok {
			// A partial response would silently become a score computed with
			// the missing attribute treated as zero, which for a negatively
			// weighted attribute reads as "not toxic". Refuse it instead.
			return nil, false, fmt.Errorf("perspective response missing attribute %q", name)
		}
		scores[storageKey(name)] = attr.SummaryScore.Value
	}
	return scores, false, nil
}

// isLanguageNotSupported reports whether a 400 body is the expected
// unsupported-language rejection rather than a real client error.
func isLanguageNotSupported(body []byte) bool {
	var parsed struct {
		Error struct {
			Details []struct {
				ErrorType string `json:"errorType"`
			} `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return false
	}
	for _, detail := range parsed.Error.Details {
		if detail.ErrorType == "LANGUAGE_NOT_SUPPORTED_BY_ATTRIBUTE" {
			return true
		}
	}
	return false
}
