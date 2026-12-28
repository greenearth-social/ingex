package language

import "testing"

func TestDetect(t *testing.T) {
	for text, want := range map[string]string{
		"I hadn't thought of it that way, thanks for explaining.": "en",
		"Mañana hará mucho calor, así que llevaré el sombrero.":   "es",
		"あなたの意見に感謝します。":                                           "ja",
		"Güvenlik zirvesinde yeni kararlar alındı.":               "tr",

		// Nothing written by the author to go on.
		"":           Undetermined,
		"👇👇 100% !!": Undetermined,
		"https://www.nytimes.com/2026/12/28/world/the-latest-news.html": Undetermined,
		"www.nytimes.com/2026/12/28/w...":                               Undetermined,
		"@alice.bsky.social #GoodMorning #Photography":                  Undetermined,

		// Links and tags do not outvote the prose around them.
		"Bugün hava çok güzel https://example.com/the-weather-is-very-nice-today #weather": "tr",
		"This is the best thing I have read all week: https://ejemplo.es/noticias/hoy":     "en",
	} {
		if got := Detect(text); got != want {
			t.Errorf("Detect(%q) = %q, want %q", text, got, want)
		}
	}
}
