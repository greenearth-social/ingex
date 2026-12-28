// Package language identifies the language a post is written in.
//
// Ranking uses it to decide whether to trust DiD's scores, which are only known
// to match Perspective's for English (greenearth-social/ingex#579). Perspective
// made that call itself by declining other languages; after it shuts down
// nothing else in the pipeline does.
package language

import (
	"regexp"
	"strings"
	"sync"

	"github.com/pemistahl/lingua-go"
)

// Undetermined is the ISO 639-2 code for text whose language cannot be told:
// no words at all, or too few to be sure.
const Undetermined = "und"

// English is the only language DiD's scores are trusted in for ranking.
const English = "en"

// notProse matches links (with or without a scheme), mentions and hashtags.
// They say nothing about the author's language, and their words are usually
// English: before this, half of all posts that were only a link came out as
// English.
var notProse = regexp.MustCompile(`https?://\S+|[@#]\S+|[\p{L}\p{N}_-]+(\.[\p{L}\p{N}_-]+)+(/\S*)?`)

// candidates are the languages Detect can return. With all 75 that lingua knows,
// ordinary Spanish or Turkish posts came out as Shona or Latin.
var candidates = []lingua.Language{
	lingua.Arabic, lingua.Basque, lingua.Bengali, lingua.Bokmal, lingua.Bulgarian,
	lingua.Catalan, lingua.Chinese, lingua.Croatian, lingua.Czech, lingua.Danish,
	lingua.Dutch, lingua.English, lingua.Estonian, lingua.Finnish, lingua.French,
	lingua.German, lingua.Greek, lingua.Hebrew, lingua.Hindi, lingua.Hungarian,
	lingua.Icelandic, lingua.Indonesian, lingua.Irish, lingua.Italian, lingua.Japanese,
	lingua.Korean, lingua.Latvian, lingua.Lithuanian, lingua.Malay, lingua.Nynorsk,
	lingua.Persian, lingua.Polish, lingua.Portuguese, lingua.Romanian, lingua.Russian,
	lingua.Serbian, lingua.Slovak, lingua.Spanish, lingua.Swedish, lingua.Tagalog,
	lingua.Tamil, lingua.Thai, lingua.Turkish, lingua.Ukrainian, lingua.Urdu,
	lingua.Vietnamese, lingua.Welsh,
}

// The models take about 800 MB of heap, which megastream's memory limit in
// scripts/deploy.sh allows for. The library's low-accuracy mode needs only 45 MB
// but recognises 89% of English posts rather than 95%.
var detector = sync.OnceValue(func() lingua.LanguageDetector {
	return lingua.NewLanguageDetectorBuilder().
		FromLanguages(candidates...).
		WithPreloadedLanguageModels().
		Build()
})

// Preload loads the models, which takes several seconds and is otherwise left to
// the first call to Detect.
func Preload() { detector() }

// Detect returns the ISO 639-1 code of the language text is written in, such as
// "en", or Undetermined. It is meant for telling English from everything else:
// close relatives such as Spanish and Portuguese are easily confused.
//
// Takes about a millisecond for a post, once the models are loaded. Safe for
// concurrent use.
func Detect(text string) string {
	detected, ok := detector().DetectLanguageOf(notProse.ReplaceAllString(text, " "))
	if !ok {
		return Undetermined
	}
	return strings.ToLower(detected.IsoCode639_1().String())
}
