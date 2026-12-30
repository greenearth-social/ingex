package common

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/greenearth/ingest/internal/embeddings"
)

func TestIsAccountDeletion(t *testing.T) {
	logger := NewLogger(false)

	tests := []struct {
		name                      string
		rawPostJSON               string
		expectedIsAccountDeletion bool
		expectedAccountStatus     string
	}{
		{
			name: "account deletion event",
			rawPostJSON: `{
				"message": {
					"kind": "account",
					"account": {
						"active": false,
						"status": "deleted",
						"did": "did:plc:test123"
					},
					"time_us": 1757450926034794
				}
			}`,
			expectedIsAccountDeletion: true,
			expectedAccountStatus:     "deleted",
		},
		{
			name: "account deactivation event",
			rawPostJSON: `{
				"message": {
					"kind": "account",
					"account": {
						"active": false,
						"status": "deactivated",
						"did": "did:plc:test123"
					},
					"time_us": 1757450926034794
				}
			}`,
			expectedIsAccountDeletion: false,
			expectedAccountStatus:     "deactivated",
		},
		{
			name: "active account event",
			rawPostJSON: `{
				"message": {
					"kind": "account",
					"account": {
						"active": true,
						"status": "active",
						"did": "did:plc:test123"
					},
					"time_us": 1757450926034794
				}
			}`,
			expectedIsAccountDeletion: false,
			expectedAccountStatus:     "",
		},
		{
			name: "regular post creation event",
			rawPostJSON: `{
				"message": {
					"commit": {
						"operation": "create",
						"record": {
							"text": "Hello world",
							"createdAt": "2024-01-01T00:00:00Z"
						}
					},
					"time_us": 1757450926034794
				}
			}`,
			expectedIsAccountDeletion: false,
			expectedAccountStatus:     "",
		},
		{
			name: "regular post deletion event",
			rawPostJSON: `{
				"message": {
					"commit": {
						"operation": "delete"
					},
					"time_us": 1757450926034794
				}
			}`,
			expectedIsAccountDeletion: false,
			expectedAccountStatus:     "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := NewMegaStreamMessage("at://test", "did:plc:test123", tt.rawPostJSON, "{}", logger)

			if got := msg.IsAccountDeletion(); got != tt.expectedIsAccountDeletion {
				t.Errorf("IsAccountDeletion() = %v, expected %v", got, tt.expectedIsAccountDeletion)
			}

			if got := msg.GetAccountStatus(); got != tt.expectedAccountStatus {
				t.Errorf("GetAccountStatus() = %q, expected %q", got, tt.expectedAccountStatus)
			}
		})
	}
}

func TestGetAccountStatus(t *testing.T) {
	logger := NewLogger(false)

	tests := []struct {
		name           string
		rawPostJSON    string
		expectedStatus string
	}{
		{
			name: "deleted status",
			rawPostJSON: `{
				"message": {
					"kind": "account",
					"account": {
						"active": false,
						"status": "deleted"
					}
				}
			}`,
			expectedStatus: "deleted",
		},
		{
			name: "deactivated status",
			rawPostJSON: `{
				"message": {
					"kind": "account",
					"account": {
						"active": false,
						"status": "deactivated"
					}
				}
			}`,
			expectedStatus: "deactivated",
		},
		{
			name: "no account event",
			rawPostJSON: `{
				"message": {
					"commit": {
						"operation": "create"
					}
				}
			}`,
			expectedStatus: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := NewMegaStreamMessage("at://test", "did:plc:test123", tt.rawPostJSON, "{}", logger)

			if got := msg.GetAccountStatus(); got != tt.expectedStatus {
				t.Errorf("GetAccountStatus() = %q, expected %q", got, tt.expectedStatus)
			}
		})
	}
}

func TestMegaStreamMessage_VideoTranscriptParsing(t *testing.T) {
	logger := NewLogger(false)

	t.Run("video with transcript", func(t *testing.T) {
		rawPostJSON := `{
			"message": {
				"commit": {
					"operation": "create",
					"record": {
						"text": "Check out this video!",
						"createdAt": "2025-12-12T02:14:25.876Z",
						"embed": {
							"$type": "app.bsky.embed.video",
							"video": {
								"ref": {"$link": "bafkreivideo1"},
								"mimeType": "video/mp4",
								"size": 8396837
							},
							"aspectRatio": {"width": 1920, "height": 1080}
						}
					}
				}
			}
		}`

		inferencesJSON := `{
			"text_embeddings": {
				"all-MiniLM-L12-v2": "abc",
				"all-MiniLM-L6-v2": "def"
			},
			"video": {
				"audio_transcription": {
					"text": "Hello world this is a transcript",
					"language": "en"
				}
			}
		}`

		msg := NewMegaStreamMessage("at://test", "did:plc:test", rawPostJSON, inferencesJSON, logger)

		if msg.GetVideoTranscript() != "Hello world this is a transcript" {
			t.Errorf("Expected transcript 'Hello world this is a transcript', got %q", msg.GetVideoTranscript())
		}
		if msg.GetVideoTranscriptLanguage() != "en" {
			t.Errorf("Expected language 'en', got %q", msg.GetVideoTranscriptLanguage())
		}
	})

	t.Run("no video transcript", func(t *testing.T) {
		rawPostJSON := `{
			"message": {
				"commit": {
					"operation": "create",
					"record": {
						"text": "Just text",
						"createdAt": "2025-01-27T12:00:00Z"
					}
				}
			}
		}`

		msg := NewMegaStreamMessage("at://test", "did:plc:test", rawPostJSON, "{}", logger)

		if msg.GetVideoTranscript() != "" {
			t.Errorf("Expected empty transcript, got %q", msg.GetVideoTranscript())
		}
		if msg.GetVideoTranscriptLanguage() != "" {
			t.Errorf("Expected empty language, got %q", msg.GetVideoTranscriptLanguage())
		}
	})

	t.Run("video transcript in CreatePostDoc", func(t *testing.T) {
		rawPostJSON := `{
			"message": {
				"commit": {
					"operation": "create",
					"record": {
						"text": "Video post",
						"createdAt": "2025-12-12T02:14:25.876Z",
						"embed": {
							"$type": "app.bsky.embed.video",
							"video": {
								"ref": {"$link": "bafkreivideo1"},
								"mimeType": "video/mp4",
								"size": 8396837
							},
							"aspectRatio": {"width": 1920, "height": 1080}
						}
					}
				}
			}
		}`

		inferencesJSON := `{
			"video": {
				"audio_transcription": {
					"text": "Transcript text here",
					"language": "es"
				}
			}
		}`

		msg := NewMegaStreamMessage("at://test", "did:plc:test", rawPostJSON, inferencesJSON, logger)
		doc := CreatePostDoc(msg, 0)

		if doc.VideoTranscript != "Transcript text here" {
			t.Errorf("Expected VideoTranscript 'Transcript text here', got %q", doc.VideoTranscript)
		}
		if doc.VideoTranscriptLanguage != "es" {
			t.Errorf("Expected VideoTranscriptLanguage 'es', got %q", doc.VideoTranscriptLanguage)
		}
	})
}

func TestMegaStreamMessage_TopicScoresParsing(t *testing.T) {
	logger := NewLogger(false)
	rawPostJSON := `{
		"message": {
			"commit": {
				"operation": "create",
				"record": {
					"text": "A post about current events",
					"createdAt": "2025-01-27T12:00:00Z"
				}
			}
		}
	}`

	tests := []struct {
		name       string
		inferences string
		want       map[string]float32
	}{
		{
			name: "all valid post text topic scores",
			inferences: `{
				"text": {
					"message.commit.record.text": {
						"topic": {
							"News & Social Concern": 0.73779296875,
							"Sports": 0.00861358642578125,
							"Science & Technology": 0.6943359375
						}
					}
				}
			}`,
			want: map[string]float32{
				"News & Social Concern": float32(0.73779296875),
				"Sports":                float32(0.00861358642578125),
				"Science & Technology":  float32(0.6943359375),
			},
		},
		{
			name: "invalid entries are skipped while zero is retained",
			inferences: `{
				"text": {
					"message.commit.record.text": {
						"topic": {
							"Sports": 0,
							"String Score": "0.7",
							"Negative Score": -0.1,
							"Score Above One": 1.1
						}
					}
				}
			}`,
			want: map[string]float32{"Sports": 0},
		},
		{
			name: "empty topic object",
			inferences: `{
				"text": {
					"message.commit.record.text": {"topic": {}}
				}
			}`,
		},
		{
			name:       "missing text analyses",
			inferences: `{}`,
		},
		{
			name: "topics on another analyzed field are ignored",
			inferences: `{
				"text": {
					"message.commit.record.embed.external.title": {
						"topic": {"Sports": 0.9}
					}
				}
			}`,
		},
		{
			name: "all invalid scores produce no map",
			inferences: `{
				"text": {
					"message.commit.record.text": {
						"topic": {
							"String Score": "0.7",
							"Score Above One": 1.1
						}
					}
				}
			}`,
		},
		{
			name:       "malformed inference JSON",
			inferences: `{"text":`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := NewMegaStreamMessage("at://test", "did:plc:test", rawPostJSON, tt.inferences, logger)
			if got := msg.GetTopicScores(); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("GetTopicScores() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCreatePostDoc_TopicScoresJSON(t *testing.T) {
	logger := NewLogger(false)
	rawPostJSON := `{
		"message": {
			"commit": {
				"operation": "create",
				"record": {
					"text": "A post",
					"createdAt": "2025-01-27T12:00:00Z"
				}
			}
		}
	}`

	withTopics := NewMegaStreamMessage("at://test", "did:plc:test", rawPostJSON, `{
		"text": {
			"message.commit.record.text": {
				"topic": {
					"News & Social Concern": 0.73779296875,
					"Sports": 0
				}
			}
		}
	}`, logger)
	want := map[string]float32{
		"News & Social Concern": float32(0.73779296875),
		"Sports":                0,
	}
	doc := CreatePostDoc(withTopics, 0)
	if !reflect.DeepEqual(doc.TopicScores, want) {
		t.Fatalf("CreatePostDoc topic scores = %v, want %v", doc.TopicScores, want)
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal post document: %v", err)
	}
	var encodedDoc map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &encodedDoc); err != nil {
		t.Fatalf("unmarshal post document JSON: %v", err)
	}
	var encodedTopics map[string]float32
	if err := json.Unmarshal(encodedDoc["topic_scores"], &encodedTopics); err != nil {
		t.Fatalf("unmarshal topic_scores: %v", err)
	}
	if !reflect.DeepEqual(encodedTopics, want) {
		t.Errorf("serialized topic_scores = %v, want %v", encodedTopics, want)
	}

	withoutTopics := CreatePostDoc(
		NewMegaStreamMessage("at://test", "did:plc:test", rawPostJSON, `{}`, logger),
		0,
	)
	encoded, err = json.Marshal(withoutTopics)
	if err != nil {
		t.Fatalf("marshal post document without topics: %v", err)
	}
	encodedDoc = nil
	if err := json.Unmarshal(encoded, &encodedDoc); err != nil {
		t.Fatalf("unmarshal post document JSON without topics: %v", err)
	}
	if _, ok := encodedDoc["topic_scores"]; ok {
		t.Errorf("missing topic scores were not omitted from post JSON: %s", encoded)
	}
}

func TestMegaStreamMessage_CreatedAtNormalization(t *testing.T) {
	logger := NewLogger(false)

	tests := []struct {
		name              string
		rawPostJSON       string
		expectedCreatedAt string
	}{
		{
			name: "UTC timestamp preserved",
			rawPostJSON: `{
				"message": {
					"commit": {
						"operation": "create",
						"record": {
							"text": "Hello",
							"createdAt": "2025-01-27T12:00:00Z"
						}
					}
				}
			}`,
			expectedCreatedAt: "2025-01-27T12:00:00Z",
		},
		{
			name: "timezone offset +05:00 normalized to UTC",
			rawPostJSON: `{
				"message": {
					"commit": {
						"operation": "create",
						"record": {
							"text": "Hello",
							"createdAt": "2025-01-27T17:00:00+05:00"
						}
					}
				}
			}`,
			expectedCreatedAt: "2025-01-27T12:00:00Z",
		},
		{
			name: "timezone offset -08:00 normalized to UTC",
			rawPostJSON: `{
				"message": {
					"commit": {
						"operation": "create",
						"record": {
							"text": "Hello",
							"createdAt": "2025-01-27T04:00:00-08:00"
						}
					}
				}
			}`,
			expectedCreatedAt: "2025-01-27T12:00:00Z",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := NewMegaStreamMessage("at://test", "did:plc:test", tt.rawPostJSON, "{}", logger)
			if got := msg.GetCreatedAt(); got != tt.expectedCreatedAt {
				t.Errorf("GetCreatedAt() = %q, expected %q", got, tt.expectedCreatedAt)
			}
		})
	}
}

// TestMegaStreamMessage_EmbeddingsParsing covers api#312 step 2 and ingex#444:
// only the families something actually reads are ingested. all_MiniLM_L6_v2 and
// google_embeddinggemma_300m are read by nothing, so parseInferences must not
// store them; all_MiniLM_L12_v2 must still be parsed, because serving reads it
// (MMR and the heavy ranker) and it is the post tower's input. Every field kept
// on a post document is paid for on the hydration path and again in _source.
func TestMegaStreamMessage_EmbeddingsParsing(t *testing.T) {
	logger := NewLogger(false)
	rawPostJSON := `{
		"message": {
			"commit": {
				"operation": "create",
				"record": {
					"text": "hello",
					"createdAt": "2025-12-12T02:14:25.876Z"
				}
			}
		}
	}`

	l12, err := embeddings.Encode([]float32{0.1, 0.2, 0.3})
	if err != nil {
		t.Fatalf("failed to encode L12 fixture: %v", err)
	}
	l6, err := embeddings.Encode([]float32{0.4, 0.5, 0.6})
	if err != nil {
		t.Fatalf("failed to encode L6 fixture: %v", err)
	}

	gemma, err := embeddings.Encode([]float32{0.7, 0.8, 0.9})
	if err != nil {
		t.Fatalf("failed to encode gemma fixture: %v", err)
	}

	inferencesJSON := fmt.Sprintf(`{
		"text_embeddings": {
			"all-MiniLM-L12-v2": %q,
			"all-MiniLM-L6-v2": %q
		},
		"video": {
			"audio_transcription": {
				"text": "a transcript",
				"language": "en",
				"embeddings": {"google/embeddinggemma-300m": %q}
			}
		}
	}`, l12, l6, gemma)

	msg := NewMegaStreamMessage("at://test", "did:plc:test", rawPostJSON, inferencesJSON, logger)
	got := msg.GetEmbeddings()

	if _, ok := got["all_MiniLM_L6_v2"]; ok {
		t.Errorf("expected all_MiniLM_L6_v2 to be dropped, but it was present: %v", got["all_MiniLM_L6_v2"])
	}
	if _, ok := got["google_embeddinggemma_300m"]; ok {
		t.Errorf("expected google_embeddinggemma_300m to be dropped, but it was present: %v", got["google_embeddinggemma_300m"])
	}
	// The transcript itself is still ingested; only its embedding is dropped.
	if msg.GetVideoTranscript() != "a transcript" {
		t.Errorf("video transcript should still be parsed, got %q", msg.GetVideoTranscript())
	}
	if _, ok := got["all_MiniLM_L12_v2"]; !ok {
		t.Errorf("expected all_MiniLM_L12_v2 to still be parsed, got %v", got)
	}
}
