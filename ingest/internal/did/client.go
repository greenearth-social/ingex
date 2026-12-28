// Package did scores post text with Dignity in Difference's keepmesane model,
// which reproduces the Perspective attributes our combined score is built
// from. It runs alongside internal/perspective during ingestion, and supplies
// the combined score for any post Perspective could not fully score.
//
// Laid out like internal/inference — client, batch, docs — because the service
// is the same shape: many texts per request. It fails open in the same way.
//
// API reference: https://models.dignityindifference.org/docs/
package did

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"time"

	"github.com/greenearth/ingest/internal/common"
	"github.com/greenearth/ingest/internal/perspective"
)

const (
	// DefaultHost is the production service. GE_DID_HOST overrides it.
	DefaultHost = "https://models.dignityindifference.org"
	// DefaultModel is pinned rather than left to the service's "latest stable",
	// so that scores change model when we decide to, not when a release ships.
	DefaultModel = "keepmesane-v1"

	scorePath = "/api/v1/score"

	// maxTextRunes is the service's per-text limit. Cutting text here loses
	// nothing: the model reads only the first 256 tokens.
	maxTextRunes = 2000

	// maxRetryAfter bounds how long a 429 may keep a caller waiting. Anything
	// longer is a spent daily quota rather than a burst.
	maxRetryAfter = time.Minute

	// The breaker counts attempts, and an attempt here is a whole chunk, so a
	// few in a row are already strong evidence.
	breakerThreshold = 5
	breakerCooldown  = 30 * time.Second
)

// attributes are the ones the combined score needs, under the names they are
// stored by, which are also the service's own.
var attributes = perspective.StorageKeys()

// ErrRateLimited means the service refused the request for exceeding the
// account's rate or daily quota, and waiting as told did not help.
var ErrRateLimited = errors.New("did: rate limited")

// ClientConfig configures the DiD client.
type ClientConfig struct {
	Host           string        // base URL; empty means DefaultHost
	APIKey         string        //nolint:gosec // G117: struct field name, not a secret value; sent as a bearer token
	Model          string        // model version; empty means DefaultModel
	Timeout        time.Duration // per-request HTTP timeout
	MaxRetries     int           // retries beyond the first attempt
	RetryBaseDelay time.Duration // base delay for exponential backoff
	MaxConnections int           // requests in flight at once; sizes the connection pool
}

// Client is an HTTP client for the DiD scoring API. Construct one per process
// and share it.
type Client struct {
	httpClient *http.Client
	config     ClientConfig
	breaker    *common.CircuitBreaker
	logger     *common.IngestLogger
}

// NewClient creates a DiD client.
func NewClient(config ClientConfig, logger *common.IngestLogger) *Client {
	if config.Host == "" {
		config.Host = DefaultHost
	}
	if config.Model == "" {
		config.Model = DefaultModel
	}
	if config.RetryBaseDelay <= 0 {
		config.RetryBaseDelay = 200 * time.Millisecond
	}
	return &Client{
		httpClient: common.NewHTTPClient(config.Timeout, config.MaxConnections),
		config:     config,
		breaker:    common.NewCircuitBreaker("did", breakerThreshold, breakerCooldown, logger),
		logger:     logger,
	}
}

// Unavailable reports whether calls are paused because the service has stopped
// answering. Score returns common.ErrCircuitOpen while they are.
func (c *Client) Unavailable() bool {
	return c.breaker.IsOpen()
}

type scoreRequest struct {
	Texts      []string `json:"texts"`
	Attributes []string `json:"attributes"`
	Model      string   `json:"model"`
}

type scoreResponse struct {
	Scores []map[string]float64 `json:"scores"`
	Model  string               `json:"model"`
}

// Score returns the raw attribute scores for each text, in input order, and the
// model version that produced them. Scores are keyed as they are stored in
// Elasticsearch, which is also how the service names them.
//
// Every returned map holds every attribute the combined score needs: a response
// with a text or an attribute missing is an error.
func (c *Client) Score(ctx context.Context, texts []string) ([]map[string]float64, string, error) {
	if len(texts) == 0 {
		return nil, "", nil
	}
	body, err := json.Marshal(scoreRequest{
		Texts:      truncateAll(texts),
		Attributes: attributes,
		Model:      c.config.Model,
	})
	if err != nil {
		return nil, "", fmt.Errorf("failed to marshal request: %w", err)
	}

	start := time.Now()
	response, err := c.doWithRetries(ctx, body, len(texts))
	c.logger.Metric("did.score.duration_ms", float64(time.Since(start).Milliseconds()))
	if err != nil {
		return nil, "", err
	}
	return response.Scores, response.Model, nil
}

func truncateAll(texts []string) []string {
	out := make([]string, len(texts))
	for i, text := range texts {
		out[i] = truncate(text)
	}
	return out
}

func truncate(text string) string {
	if len(text) <= maxTextRunes { // bytes, so never fewer than the runes
		return text
	}
	runes := 0
	for i := range text {
		if runes == maxTextRunes {
			return text[:i]
		}
		runes++
	}
	return text
}

// attemptError is a failed attempt and what it means for the next one.
type attemptError struct {
	err       error
	retryable bool
	// retryAfter is how long the service asked us to wait, if it said.
	retryAfter time.Duration
}

func (c *Client) doWithRetries(ctx context.Context, body []byte, want int) (*scoreResponse, error) {
	var last *attemptError
	for attempt := 0; attempt <= c.config.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := c.waitToRetry(ctx, attempt, last); err != nil {
				return nil, err
			}
		}
		if !c.breaker.Allow() {
			return nil, common.ErrCircuitOpen
		}

		response, failure := c.doOnce(ctx, body, want)
		if failure == nil {
			c.breaker.Success()
			return response, nil
		}
		switch {
		case ctx.Err() != nil, errors.Is(failure.err, ErrRateLimited):
			// Neither our own deadline nor a quota refusal means the service
			// is down, and the refusal comes with its own waiting time.
			c.breaker.Abandon()
		default:
			c.breaker.Failure(failure.err)
		}
		if !failure.retryable {
			return nil, failure.err
		}
		c.logger.Debug("DiD request attempt %d failed (retryable): %v", attempt+1, failure.err)
		last = failure
	}
	return nil, fmt.Errorf("did request failed after %d attempts: %w", c.config.MaxRetries+1, last.err)
}

// waitToRetry sleeps before a retry: for as long as the service asked, or with
// exponential backoff if it did not say. Returns the last failure at once when
// the wait would outlast ctx, so the time goes to the rest of the batch.
func (c *Client) waitToRetry(ctx context.Context, attempt int, last *attemptError) error {
	delay := last.retryAfter
	if delay <= 0 {
		delay = c.config.RetryBaseDelay * (1 << (attempt - 1))
	}
	delay += time.Duration(rand.Int63n(int64(c.config.RetryBaseDelay) + 1)) //nolint:gosec // G404: jitter does not need crypto randomness

	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < delay {
		return last.err
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Client) doOnce(ctx context.Context, body []byte, want int) (*scoreResponse, *attemptError) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.config.Host+scorePath, bytes.NewReader(body))
	if err != nil {
		return nil, &attemptError{err: fmt.Errorf("failed to create request: %w", err)}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.config.APIKey)

	resp, err := c.httpClient.Do(req) //nolint:gosec // G704: Host comes from service configuration, not user input
	if err != nil {
		return nil, &attemptError{err: fmt.Errorf("did request failed: %w", err), retryable: ctx.Err() == nil}
	}
	defer func() {
		_ = resp.Body.Close() // Ignore error in cleanup
	}()

	if resp.StatusCode != http.StatusOK {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if resp.StatusCode == http.StatusTooManyRequests {
			c.logger.Metric("did.score.rate_limited_count", 1)
			after := parseRetryAfter(resp.Header.Get("Retry-After"))
			return nil, &attemptError{
				err:        fmt.Errorf("%w: %s", ErrRateLimited, detail),
				retryable:  after <= maxRetryAfter,
				retryAfter: after,
			}
		}
		return nil, &attemptError{
			err:       fmt.Errorf("did returned status %d: %s", resp.StatusCode, detail),
			retryable: resp.StatusCode >= 500,
		}
	}

	var parsed scoreResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, &attemptError{err: fmt.Errorf("failed to decode response: %w", err), retryable: ctx.Err() == nil}
	}
	if err := validate(&parsed, want); err != nil {
		return nil, &attemptError{err: err}
	}
	return &parsed, nil
}

// validate rejects a response whose scores cannot be attached by position or
// combined. A missing attribute would otherwise count as zero, which for the
// negatively weighted ones reads as "not toxic".
func validate(response *scoreResponse, want int) error {
	if len(response.Scores) != want {
		return fmt.Errorf("did returned %d scores for %d texts", len(response.Scores), want)
	}
	if response.Model == "" {
		return errors.New("did response does not name its model")
	}
	for i, scores := range response.Scores {
		if key, ok := missingAttribute(scores); ok {
			return fmt.Errorf("did response for text %d is missing attribute %q", i, key)
		}
	}
	return nil
}

func missingAttribute(scores map[string]float64) (string, bool) {
	for _, key := range attributes {
		if _, ok := scores[key]; !ok {
			return key, true
		}
	}
	return "", false
}

// parseRetryAfter reads a Retry-After header in seconds. The service documents
// fractional waits, so this accepts them. Zero means absent or unreadable.
func parseRetryAfter(value string) time.Duration {
	seconds, err := strconv.ParseFloat(value, 64)
	if err != nil || seconds <= 0 {
		return 0
	}
	// A daily quota resets within a day; the cap only guards the conversion.
	return time.Duration(min(seconds, 86400) * float64(time.Second))
}
