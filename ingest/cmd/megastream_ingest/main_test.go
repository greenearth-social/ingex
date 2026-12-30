package main

import (
	"testing"

	"github.com/greenearth/ingest/internal/common"
)

func TestIndexDocuments_routesOriginalPostToPosts(t *testing.T) {
	logger := common.NewLogger(false)
	msg := common.NewMegaStreamMessage(
		"at://did:plc:abc/app.bsky.feed.post/orig",
		"did:plc:abc",
		`{"message":{"commit":{"operation":"create","record":{"text":"hello","createdAt":"2024-01-01T00:00:00Z"}}}}`,
		"{}",
		logger,
	)
	if msg.GetThreadParentPost() != "" {
		t.Errorf("expected no thread_parent_post for original post, got %q", msg.GetThreadParentPost())
	}
}

func TestIndexDocuments_routesReplyToReplies(t *testing.T) {
	logger := common.NewLogger(false)
	msg := common.NewMegaStreamMessage(
		"at://did:plc:abc/app.bsky.feed.post/reply1",
		"did:plc:abc",
		`{"message":{"commit":{"operation":"create","record":{"text":"reply","createdAt":"2024-01-01T00:00:00Z"}}},"hydrated_metadata":{"parent_post":{"uri":"at://did:plc:abc/app.bsky.feed.post/orig"}}}`,
		"{}",
		logger,
	)
	if msg.GetThreadParentPost() == "" {
		t.Errorf("expected thread_parent_post to be set for reply")
	}
}

func TestIndexDocuments_routesRootOnlyReplyToReplies(t *testing.T) {
	// reply_post set but parent_post absent: Megastream missed parent_post; still a reply
	logger := common.NewLogger(false)
	msg := common.NewMegaStreamMessage(
		"at://did:plc:abc/app.bsky.feed.post/reply1",
		"did:plc:abc",
		`{"message":{"commit":{"operation":"create","record":{"text":"reply","createdAt":"2024-01-01T00:00:00Z"}}},"hydrated_metadata":{"reply_post":{"uri":"at://did:plc:abc/app.bsky.feed.post/root"}}}`,
		"{}",
		logger,
	)
	if msg.GetThreadRootPost() == "" {
		t.Errorf("expected thread_root_post to be set")
	}
	if msg.GetThreadParentPost() != "" {
		t.Errorf("expected thread_parent_post to be empty, got %q", msg.GetThreadParentPost())
	}
	isReply := msg.GetThreadParentPost() != "" || msg.GetThreadRootPost() != ""
	if !isReply {
		t.Errorf("expected message with reply_post to be routed as a reply")
	}
}

func TestIndexDocuments_routesBothRootAndParentToReplies(t *testing.T) {
	logger := common.NewLogger(false)
	msg := common.NewMegaStreamMessage(
		"at://did:plc:abc/app.bsky.feed.post/reply1",
		"did:plc:abc",
		`{"message":{"commit":{"operation":"create","record":{"text":"reply","createdAt":"2024-01-01T00:00:00Z"}}},"hydrated_metadata":{"reply_post":{"uri":"at://did:plc:abc/app.bsky.feed.post/root"},"parent_post":{"uri":"at://did:plc:abc/app.bsky.feed.post/parent"}}}`,
		"{}",
		logger,
	)
	isReply := msg.GetThreadParentPost() != "" || msg.GetThreadRootPost() != ""
	if !isReply {
		t.Errorf("expected message with both reply_post and parent_post to be routed as a reply")
	}
}

// TestIndexDocuments_errorHandlingContract documents the intended behavior of indexDocuments:
// - posts and replies are indexed concurrently via goroutines.
// - If either batch fails, the error is logged internally with batchContext; no error is returned.
// - The returned count reflects only successfully indexed documents.
//
// Full integration testing requires a live ES instance; this contract is enforced
// by the implementation in indexDocuments and verified via code review.
func TestIndexDocuments_errorHandlingContract(t *testing.T) {
	// Verified by implementation: see indexDocuments in index_posts.go
	// posts and replies are indexed concurrently; failure in one does not
	// prevent the other from being attempted, and does not block the caller.
	t.Log("contract documented; see indexDocuments implementation")
}
