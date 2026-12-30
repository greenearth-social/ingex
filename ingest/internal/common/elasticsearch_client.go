package common

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"

	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/elastic/go-elasticsearch/v9"
)

// ElasticsearchConfig holds configuration for Elasticsearch connection
type ElasticsearchConfig struct {
	URL           string
	APIKey        string //nolint:gosec // G117: struct field name, not a secret value
	SkipTLSVerify bool
}

// NewElasticsearchClient creates and tests a new Elasticsearch client
func NewElasticsearchClient(config ElasticsearchConfig, logger *IngestLogger) (*elasticsearch.Client, error) {
	return NewElasticsearchClientWithContext(context.Background(), config, logger)
}

// NewElasticsearchClientWithContext creates a client and checks its connection using ctx.
// The startup request must honor cancellation too: ownership can be lost before
// ingestion reaches its normal processing loop. Later requests supply their own contexts.
func NewElasticsearchClientWithContext(ctx context.Context, config ElasticsearchConfig, logger *IngestLogger) (*elasticsearch.Client, error) {
	opts := []elasticsearch.Option{
		elasticsearch.WithAddresses(config.URL),
		elasticsearch.WithAPIKey(config.APIKey),
	}

	if config.SkipTLSVerify {
		logger.Info("TLS certificate verification disabled (local development mode)")
		opts = append(opts, elasticsearch.WithTransportOptions(
			elastictransport.WithTransport(&http.Transport{
				TLSClientConfig: &tls.Config{
					InsecureSkipVerify: true, // nolint:gosec // G402: Required for local development with self-signed certs
				},
			}),
		))
	}

	client, err := elasticsearch.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create Elasticsearch client: %w", err)
	}

	res, err := client.Info(client.Info.WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Elasticsearch: %w", err)
	}
	if err := res.Body.Close(); err != nil {
		logger.Error("Failed to close response body: %v", err)
	}

	logger.Info("Connected to Elasticsearch at %s", config.URL)
	return client, nil
}
