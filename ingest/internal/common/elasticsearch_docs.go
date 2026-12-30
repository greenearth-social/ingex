package common

import (
	"encoding/json"
	"time"
)

// Float32Array is a wrapper for []float32 that ensures values are always marshaled as floats
type Float32Array []float32

// MarshalJSON implements custom JSON marshaling to ensure floats are serialized with decimals
func (f Float32Array) MarshalJSON() ([]byte, error) {
	if f == nil {
		return []byte("null"), nil
	}
	// Convert to []float64 which json.Marshal handles more reliably as floats
	float64Array := make([]float64, len(f))
	for i, v := range f {
		float64Array[i] = float64(v)
	}
	return json.Marshal(float64Array)
}

// MediaItem represents an embedded media item (image or video) in a post
type MediaItem struct {
	ID          string  `json:"id"`
	MediaType   string  `json:"media_type"`
	MimeType    string  `json:"mime_type"`
	Size        int64   `json:"size"`
	AspectRatio float64 `json:"aspect_ratio"`
	Width       int     `json:"width"`
	Height      int     `json:"height"`
	AltText     string  `json:"alt_text,omitempty"`
}

// ExternalEmbed represents an external link card embed
type ExternalEmbed struct {
	URI         string `json:"uri"`
	Title       string `json:"title,omitempty"`
	Description string `json:"description,omitempty"`
}

// CombinedPerspectiveScoreMetadata identifies the model whose attributes produced
// the selected combined score. DataComplete means all attributes required by the
// combined-score formula were available; false must remain explicit in storage.
type CombinedPerspectiveScoreMetadata struct {
	ModelID      string `json:"model_id" parquet:"model_id"`
	DataComplete bool   `json:"data_complete" parquet:"data_complete"`
}

// ESDoc is the constraint for document types that can be bulk-indexed.
type ESDoc interface {
	esAtURI() string
	esAuthorDID() string
}

// PostDoc is the document structure for indexing original posts.
// Reply-specific fields (ThreadParentPost, ThreadRootPost) are intentionally absent.
type PostDoc struct {
	AtURI                   string                  `json:"at_uri"`
	AuthorDID               string                  `json:"author_did"`
	Content                 string                  `json:"content"`
	CreatedAt               string                  `json:"created_at"`
	QuotePost               string                  `json:"quote_post"`
	Embeddings              map[string]Float32Array `json:"embeddings,omitempty"`
	PostEmbeddingModelUUID  string                  `json:"ge_post_embedding_model_uuid"`
	TopicScores             map[string]float32      `json:"topic_scores,omitempty"`
	IndexedAt               string                  `json:"indexed_at"`
	LikeCount               int                     `json:"like_count"`
	Media                   []MediaItem             `json:"media"`
	ContainsImages          bool                    `json:"contains_images"`
	ContainsVideo           bool                    `json:"contains_video"`
	ImageCount              int                     `json:"image_count"`
	VideoCount              int                     `json:"video_count"`
	MediaCount              int                     `json:"media_count"`
	ExternalEmbed           *ExternalEmbed          `json:"external_embed"`
	VideoTranscript         string                  `json:"video_transcript"`
	VideoTranscriptLanguage string                  `json:"video_transcript_language"`

	// Raw Perspective attributes and the selected combined score for ranking.
	// The combined score's attribute source is identified by its metadata. It is
	// DiD's on new posts; older ones may have Perspective's.
	//
	// CombinedPerspectiveScore is a pointer because 0.0 is a meaningful score
	// (maximally toxic) that a plain float64 with omitempty would omit.
	// PerspectiveScoredAt records a Perspective outcome and stops Perspective
	// retries. It can accompany partial or absent raw scores, such as the
	// multilingual subset from which the PRC formula cannot be computed.
	// It says nothing about whether a backup scorer can produce a result.
	// An absent timestamp allows another Perspective attempt.
	PerspectiveScores        map[string]float64 `json:"perspective_scores,omitempty"`
	CombinedPerspectiveScore *float64           `json:"combined_perspective_score,omitempty"`
	PerspectiveScoredAt      string             `json:"perspective_scored_at,omitempty"`

	// Legacy combined scores have no metadata and were produced by Perspective.
	CombinedPerspectiveScoreMetadata *CombinedPerspectiveScoreMetadata `json:"combined_perspective_score_metadata,omitempty"`

	// One alternative model's raw attributes, kept separately from Perspective's
	// labels: DiD's, written by internal/did (ingex#579).
	// Its model ID and timestamp track that scorer's outcome independently.
	ConstructiveScores   map[string]float64 `json:"constructive_scores,omitempty"`
	ConstructiveModelID  string             `json:"constructive_model_id,omitempty"`
	ConstructiveScoredAt string             `json:"constructive_scored_at,omitempty"`

	// Language is what Content is written in (ISO 639-1), or "und" if that
	// cannot be told. The api uses a combined score from DiD only when this is
	// "en". Absent on posts indexed before it was added.
	Language string `json:"language,omitempty"`
}

func (d PostDoc) esAtURI() string     { return d.AtURI }
func (d PostDoc) esAuthorDID() string { return d.AuthorDID }

// ReplyDoc is the document structure for indexing replies.
// Includes thread join fields; omits PostEmbeddingModelUUID (replies don't receive post-tower embeddings).
type ReplyDoc struct {
	AtURI                   string                  `json:"at_uri"`
	AuthorDID               string                  `json:"author_did"`
	Content                 string                  `json:"content"`
	CreatedAt               string                  `json:"created_at"`
	ThreadRootPost          string                  `json:"thread_root_post"`
	ThreadParentPost        string                  `json:"thread_parent_post"`
	QuotePost               string                  `json:"quote_post"`
	Embeddings              map[string]Float32Array `json:"embeddings,omitempty"`
	IndexedAt               string                  `json:"indexed_at"`
	LikeCount               int                     `json:"like_count"`
	Media                   []MediaItem             `json:"media"`
	ContainsImages          bool                    `json:"contains_images"`
	ContainsVideo           bool                    `json:"contains_video"`
	ImageCount              int                     `json:"image_count"`
	VideoCount              int                     `json:"video_count"`
	MediaCount              int                     `json:"media_count"`
	ExternalEmbed           *ExternalEmbed          `json:"external_embed"`
	VideoTranscript         string                  `json:"video_transcript"`
	VideoTranscriptLanguage string                  `json:"video_transcript_language"`
}

func (d ReplyDoc) esAtURI() string     { return d.AtURI }
func (d ReplyDoc) esAuthorDID() string { return d.AuthorDID }

// PostTombstoneDoc represents the document structure for post deletion tombstones
type PostTombstoneDoc struct {
	AtURI     string `json:"at_uri"`
	AuthorDID string `json:"author_did"`
	DeletedAt string `json:"deleted_at"`
	IndexedAt string `json:"indexed_at"`
}

// LikeDoc represents the document structure for indexing likes
type LikeDoc struct {
	AtURI      string `json:"at_uri"`
	SubjectURI string `json:"subject_uri"`
	AuthorDID  string `json:"author_did"`
	CreatedAt  string `json:"created_at"`
	IndexedAt  string `json:"indexed_at"`
}

// LikeTombstoneDoc represents the document structure for like deletion tombstones
type LikeTombstoneDoc struct {
	AtURI      string `json:"at_uri"`
	AuthorDID  string `json:"author_did"`
	SubjectURI string `json:"subject_uri"`
	DeletedAt  string `json:"deleted_at"`
	IndexedAt  string `json:"indexed_at"`
}

func msgEmbeddings(msg MegaStreamMessage) map[string]Float32Array {
	raw := msg.GetEmbeddings()
	if raw == nil {
		return nil
	}
	out := make(map[string]Float32Array, len(raw))
	for k, v := range raw {
		out[k] = Float32Array(v)
	}
	return out
}

func msgMediaCounts(msg MegaStreamMessage) (media []MediaItem, imageCount, videoCount, mediaCount int, containsImages, containsVideo bool) {
	media = msg.GetMedia()
	for _, item := range media {
		switch item.MediaType {
		case "image":
			imageCount++
		case "video":
			videoCount++
		}
	}
	mediaCount = len(media)
	containsImages = imageCount > 0
	containsVideo = videoCount > 0
	return
}

// CreatePostDoc creates a PostDoc from a MegaStreamMessage for indexing into posts-*.
func CreatePostDoc(msg MegaStreamMessage, likeCount int) PostDoc {
	media, imageCount, videoCount, mediaCount, containsImages, containsVideo := msgMediaCounts(msg)
	return PostDoc{
		AtURI:                   msg.GetAtURI(),
		AuthorDID:               msg.GetAuthorDID(),
		Content:                 msg.GetContent(),
		CreatedAt:               msg.GetCreatedAt(),
		QuotePost:               msg.GetQuotePost(),
		Embeddings:              msgEmbeddings(msg),
		TopicScores:             msg.GetTopicScores(),
		IndexedAt:               time.Now().UTC().Format(time.RFC3339),
		LikeCount:               likeCount,
		Media:                   media,
		ContainsImages:          containsImages,
		ContainsVideo:           containsVideo,
		ImageCount:              imageCount,
		VideoCount:              videoCount,
		MediaCount:              mediaCount,
		ExternalEmbed:           msg.GetExternalEmbed(),
		VideoTranscript:         msg.GetVideoTranscript(),
		VideoTranscriptLanguage: msg.GetVideoTranscriptLanguage(),
	}
}

// CreateReplyDoc creates a ReplyDoc from a MegaStreamMessage for indexing into replies-*.
func CreateReplyDoc(msg MegaStreamMessage, likeCount int) ReplyDoc {
	media, imageCount, videoCount, mediaCount, containsImages, containsVideo := msgMediaCounts(msg)
	return ReplyDoc{
		AtURI:                   msg.GetAtURI(),
		AuthorDID:               msg.GetAuthorDID(),
		Content:                 msg.GetContent(),
		CreatedAt:               msg.GetCreatedAt(),
		ThreadRootPost:          msg.GetThreadRootPost(),
		ThreadParentPost:        msg.GetThreadParentPost(),
		QuotePost:               msg.GetQuotePost(),
		Embeddings:              msgEmbeddings(msg),
		IndexedAt:               time.Now().UTC().Format(time.RFC3339),
		LikeCount:               likeCount,
		Media:                   media,
		ContainsImages:          containsImages,
		ContainsVideo:           containsVideo,
		ImageCount:              imageCount,
		VideoCount:              videoCount,
		MediaCount:              mediaCount,
		ExternalEmbed:           msg.GetExternalEmbed(),
		VideoTranscript:         msg.GetVideoTranscript(),
		VideoTranscriptLanguage: msg.GetVideoTranscriptLanguage(),
	}
}

// CreatePostTombstoneDoc creates a PostTombstoneDoc from a MegaStreamMessage
func CreatePostTombstoneDoc(msg MegaStreamMessage) PostTombstoneDoc {
	now := time.Now().UTC()
	deletedAt := now

	if timeUs := msg.GetTimeUs(); timeUs > 0 {
		deletedAt = time.Unix(0, timeUs*1000)
	}

	return PostTombstoneDoc{
		AtURI:     msg.GetAtURI(),
		AuthorDID: msg.GetAuthorDID(),
		DeletedAt: deletedAt.Format(time.RFC3339),
		IndexedAt: now.Format(time.RFC3339),
	}
}

// CreateLikeDoc creates a LikeDoc from a JetstreamMessage
func CreateLikeDoc(msg JetstreamMessage) LikeDoc {
	return LikeDoc{
		AtURI:      msg.GetAtURI(),
		SubjectURI: msg.GetSubjectURI(),
		AuthorDID:  msg.GetAuthorDID(),
		CreatedAt:  msg.GetCreatedAt(),
		IndexedAt:  time.Now().UTC().Format(time.RFC3339),
	}
}

// CreateLikeTombstoneDoc creates a LikeTombstoneDoc from a JetstreamMessage and subject URI
func CreateLikeTombstoneDoc(msg JetstreamMessage, subjectURI string) LikeTombstoneDoc {
	now := time.Now().UTC()
	deletedAt := now

	if timeUs := msg.GetTimeUs(); timeUs > 0 {
		deletedAt = time.Unix(0, timeUs*1000)
	}

	return LikeTombstoneDoc{
		AtURI:      msg.GetAtURI(),
		AuthorDID:  msg.GetAuthorDID(),
		SubjectURI: subjectURI,
		DeletedAt:  deletedAt.Format(time.RFC3339),
		IndexedAt:  now.Format(time.RFC3339),
	}
}

// InferenceDoc is the document stored in the inferences index
type InferenceDoc struct {
	AtURI      string          `json:"at_uri"`
	Inferences json.RawMessage `json:"inferences"`
	IndexedAt  string          `json:"indexed_at"`
}
