package common

import "github.com/greenearth/ingest/internal/embeddings"

// GEPostEmbeddingFamily is the post-tower output vector (128d, the one
// two-tower kNN searches). ContentEmbeddingFamily is the MiniLM L12 content
// vector: it stays on post documents because serving reads it (MMR
// diversification and both rankers) and because it is the post tower's input.
const (
	GEPostEmbeddingFamily  = "ge_post_embedding"
	ContentEmbeddingFamily = "all_MiniLM_L12_v2"
)

// ExportedEmbeddingFamilies are the families written to Parquet: the post
// tower's output and the content vector that is its input, which training
// needs in order to retrain the tower. Families that are no longer ingested
// (ingex#444) stay out — they are recoverable from the megastream archives if
// a use case appears, and exporting them only inflates every extract.
var ExportedEmbeddingFamilies = []string{GEPostEmbeddingFamily, ContentEmbeddingFamily}

// ExtractPost represents the shared post and reply structure for Parquet serialization.
// Field names match the expected parquet output format
type ExtractPost struct {
	DID             string            `json:"did" parquet:"did"`
	AtURI           string            `json:"at_uri" parquet:"at_uri"`
	EmbedQuoteURI   string            `json:"embed_quote_uri,omitempty" parquet:"embed_quote_uri,optional"`
	InsertedAt      string            `json:"inserted_at" parquet:"inserted_at"`
	RecordCreatedAt string            `json:"record_created_at" parquet:"record_created_at"`
	RecordText      string            `json:"record_text" parquet:"record_text"`
	ContainsImages  bool              `json:"contains_images" parquet:"contains_images"`
	ContainsVideo   bool              `json:"contains_video" parquet:"contains_video"`
	ReplyParentURI  string            `json:"reply_parent_uri,omitempty" parquet:"reply_parent_uri,optional"`
	ReplyRootURI    string            `json:"reply_root_uri,omitempty" parquet:"reply_root_uri,optional"`
	Embeddings      map[string]string `json:"embeddings,omitempty" parquet:"embeddings,optional"` // model name -> base85-encoded embedding string

	// Perspective conversational-quality scores (api#368). Exported because
	// the Perspective API sunsets in January and these are the labels for
	// training a replacement classifier — the reason scoring moved to ingest
	// in the first place.
	//
	// PerspectiveScores holds the raw Perspective attributes. The selected
	// combined score identifies its attribute source in its metadata and is a
	// pointer so an absent score stays distinguishable from a genuine 0.0.
	// PerspectiveScoredAt records only Perspective's outcome. It can accompany
	// partial multilingual labels (toxicity, identity_attack, insult, threat)
	// or no labels; neither case should trigger another Perspective attempt
	// or imply that a backup scorer cannot succeed. An absent attribute means
	// no score for that attribute, never 0.0.
	PerspectiveScores        map[string]float64 `json:"perspective_scores,omitempty" parquet:"perspective_scores,optional"`
	CombinedPerspectiveScore *float64           `json:"combined_perspective_score,omitempty" parquet:"combined_perspective_score,optional"`
	PerspectiveScoredAt      string             `json:"perspective_scored_at,omitempty" parquet:"perspective_scored_at,optional"`
	// A score without metadata is a legacy Perspective result. Keep absent
	// metadata distinct from an explicit data_complete=false result.
	CombinedPerspectiveScoreMetadata *CombinedPerspectiveScoreMetadata `json:"combined_perspective_score_metadata,omitempty" parquet:"combined_perspective_score_metadata,optional"`

	// The second scorer's results (DiD, ingex#579), with the model that
	// produced them. Absent on posts indexed before it was added.
	ConstructiveScores   map[string]float64 `json:"constructive_scores,omitempty" parquet:"constructive_scores,optional"`
	ConstructiveModelID  string             `json:"constructive_model_id,omitempty" parquet:"constructive_model_id,optional"`
	ConstructiveScoredAt string             `json:"constructive_scored_at,omitempty" parquet:"constructive_scored_at,optional"`

	// ISO 639-1 code of RecordText's language, or "und". See PostDoc.
	Language string `json:"language,omitempty" parquet:"language,optional"`
}

// HitToExtractPost converts an Elasticsearch Hit to an ExtractPost
func HitToExtractPost(hit Hit) ExtractPost {
	extractPost := ExtractPost{
		DID:             hit.Source.AuthorDID,
		AtURI:           hit.Source.AtURI,
		EmbedQuoteURI:   hit.Source.QuotePost,
		InsertedAt:      hit.Source.IndexedAt,
		RecordCreatedAt: hit.Source.CreatedAt,
		RecordText:      hit.Source.Content,
		ContainsImages:  hit.Source.ContainsImages,
		ContainsVideo:   hit.Source.ContainsVideo,
		ReplyParentURI:  hit.Source.ThreadParentPost,
		ReplyRootURI:    hit.Source.ThreadRootPost,

		PerspectiveScores:                hit.Source.PerspectiveScores,
		CombinedPerspectiveScore:         hit.Source.CombinedPerspectiveScore,
		PerspectiveScoredAt:              hit.Source.PerspectiveScoredAt,
		CombinedPerspectiveScoreMetadata: hit.Source.CombinedPerspectiveScoreMetadata,
		ConstructiveScores:               hit.Source.ConstructiveScores,
		ConstructiveModelID:              hit.Source.ConstructiveModelID,
		ConstructiveScoredAt:             hit.Source.ConstructiveScoredAt,
		Language:                         hit.Source.Language,
	}

	// Export only the families in ExportedEmbeddingFamilies; anything else a
	// document still carries from an older mapping is dropped here rather than
	// inflating the extract. embeddingsFromHit prefers the "docvalue_fields"
	// API over _source, which is how indexed dense_vector fields are read back.
	if hitEmbeddings := embeddingsFromHit(hit); len(hitEmbeddings) > 0 {
		for _, modelName := range ExportedEmbeddingFamilies {
			floatArray, ok := hitEmbeddings[modelName]
			if !ok {
				continue
			}
			encoded, err := embeddings.Encode(floatArray)
			if err != nil {
				continue // Silently skip embeddings that fail to encode
			}
			if extractPost.Embeddings == nil {
				extractPost.Embeddings = make(map[string]string, len(ExportedEmbeddingFamilies))
			}
			extractPost.Embeddings[modelName] = encoded
		}
	}

	return extractPost
}

// HitsToExtractPosts converts multiple Elasticsearch Hits to ExtractPosts
func HitsToExtractPosts(hits []Hit) []ExtractPost {
	posts := make([]ExtractPost, len(hits))
	for i, hit := range hits {
		posts[i] = HitToExtractPost(hit)
	}
	return posts
}

// ExtractLike represents the Like document structure for Parquet serialization
type ExtractLike struct {
	DID             string `json:"did" parquet:"did"`
	SubjectURI      string `json:"subject_uri" parquet:"subject_uri"`
	InsertedAt      string `json:"inserted_at" parquet:"inserted_at"`
	RecordCreatedAt string `json:"record_created_at" parquet:"record_created_at"`
}

// LikeHitToExtractLike converts an Elasticsearch LikeHit to an ExtractLike
func LikeHitToExtractLike(hit LikeHit) ExtractLike {
	return ExtractLike{
		DID:             hit.Source.AuthorDID,
		SubjectURI:      hit.Source.SubjectURI,
		InsertedAt:      hit.Source.IndexedAt,
		RecordCreatedAt: hit.Source.CreatedAt,
	}
}

// LikeHitsToExtractLikes converts multiple Elasticsearch LikeHits to ExtractLikes
func LikeHitsToExtractLikes(hits []LikeHit) []ExtractLike {
	likes := make([]ExtractLike, len(hits))
	for i, hit := range hits {
		likes[i] = LikeHitToExtractLike(hit)
	}
	return likes
}

// ExtractHashtag represents the Hashtag document structure for Parquet serialization
type ExtractHashtag struct {
	Hashtag string `json:"hashtag" parquet:"hashtag"`
	Hour    string `json:"hour" parquet:"hour"`
	Count   int    `json:"count" parquet:"count"`
}

// ExtractInference represents the Inference document structure for Parquet serialization
type ExtractInference struct {
	AtURI      string `json:"at_uri" parquet:"at_uri"`
	IndexedAt  string `json:"indexed_at" parquet:"indexed_at"`
	Inferences string `json:"inferences" parquet:"inferences"`
}

// InferenceHitToExtractInference converts an Elasticsearch InferenceHit to an ExtractInference
func InferenceHitToExtractInference(hit InferenceHit) ExtractInference {
	return ExtractInference{
		AtURI:      hit.Source.AtURI,
		IndexedAt:  hit.Source.IndexedAt,
		Inferences: string(hit.Source.Inferences),
	}
}

// InferenceHitsToExtractInferences converts multiple Elasticsearch InferenceHits to ExtractInferences
func InferenceHitsToExtractInferences(hits []InferenceHit) []ExtractInference {
	inferences := make([]ExtractInference, len(hits))
	for i, hit := range hits {
		inferences[i] = InferenceHitToExtractInference(hit)
	}
	return inferences
}

// HashtagHitToExtractHashtag converts an Elasticsearch HashtagHit to an ExtractHashtag
func HashtagHitToExtractHashtag(hit HashtagHit) ExtractHashtag {
	return ExtractHashtag{
		Hashtag: hit.Source.Hashtag,
		Hour:    hit.Source.Hour,
		Count:   hit.Source.Count,
	}
}

// HashtagHitsToExtractHashtags converts multiple Elasticsearch HashtagHits to ExtractHashtags
func HashtagHitsToExtractHashtags(hits []HashtagHit) []ExtractHashtag {
	hashtags := make([]ExtractHashtag, len(hits))
	for i, hit := range hits {
		hashtags[i] = HashtagHitToExtractHashtag(hit)
	}
	return hashtags
}
