package overlays

import (
	"context"
	"encoding/json"
	"fmt"
	"image/color"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/store"
	"github.com/go-chi/chi/v5"
)

func TestPostersPlusShareLinkDropsKeysAndExpandsShortNames(t *testing.T) {
	link := "https://pp.example/poster?tmdb_id={tmdb_id?}&imdb_id={imdb_id?}&type={type}&shape={shape}" +
		"&access_key=SECRET-A&tmdb_key=SECRET-B&mdblist_key=SECRET-C&rdm=4&rating_display_mode=2" +
		"&vpcb=0&sm=notch&mw=lb:.8,rt:.2&lf=oswald&share=1"
	got, err := readPostersPlusDesign(strings.NewReader(link))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "SECRET") || strings.Contains(string(raw), "pp.example") {
		t.Fatalf("import leaked a key or the link's host: %s", raw)
	}
	for _, name := range []string{"access_key", "imdb_id", "mdblist_key", "tmdb_id", "tmdb_key", "type"} {
		if !strings.Contains(strings.Join(got.Removed, ","), name) {
			t.Fatalf("removed = %v, missing %s", got.Removed, name)
		}
	}
	// The long spelling wins over the short one, as upstream reads it.
	if got.Design.RatingLayout != RatingLayoutClean || got.Design.RibbonShape != RibbonShapeNotch || got.Design.Vignette != VignetteDark {
		t.Fatalf("design = %+v", got.Design)
	}
	if got.Shape != "portrait" {
		t.Fatalf("shape = %q", got.Shape)
	}
	if !hasPostersPlusRow(got, "Label font: oswald", "ready") || got.Design.Layers == nil || got.Design.Layers.Font != "oswald" {
		t.Fatalf("font not reported: %+v", got.Report)
	}
	if !hasPostersPlusRow(got, "movie_weights", "skipped") {
		t.Fatalf("weights not reported as data: %+v", got.Report)
	}
}

func TestPostersPlusDefaultsAreReported(t *testing.T) {
	got, err := readPostersPlusDesign(strings.NewReader("share=1"))
	if err != nil {
		t.Fatal(err)
	}
	// Upstream defaults: Rating Bar, diagonal sash, dark high bands, Quality Notch, Inter.
	if got.Design.RatingLayout != RatingLayoutScoreBar || got.Design.RibbonShape != RibbonShapeSash ||
		got.Design.Vignette != VignetteDark || got.Design.ArtworkMode != ArtworkModeTextless {
		t.Fatalf("design = %+v", got.Design)
	}
	for _, name := range []string{"Dark top shade (high)", "Dark bottom shade (high)", "Rating bar", "Label font: inter", "Quality notch"} {
		found := false
		for _, row := range got.Report {
			found = found || row.Name == name
		}
		if !found {
			t.Fatalf("default element %q not reported: %+v", name, got.Report)
		}
	}
	// Ready means the fidelity corpus proves the layer; keep this list in
	// step with what scripts/postersplus-fidelity measures.
	exact := map[string]bool{
		"Textless artwork with title logo": true, "Logo size and position": true,
		"Dark top shade (high)": true, "Dark bottom shade (high)": true, "Label font: inter": true,
		"Minimalist line": true, "Rating text colour": true, "Diagonal sash": true, "Clean rating": true, "Rating bar": true, "Quality notch": true,
	}
	for _, row := range got.Report {
		if row.Status == "ready" && !exact[row.Name] {
			t.Fatalf("only proven layers may be ready: %+v", row)
		}
	}
}

func TestPostersPlusLandscapeReadsLandscapeValues(t *testing.T) {
	got, err := readPostersPlusDesign(strings.NewReader("shape=landscape&_art=original&rdm=3&_vpcb=0&vpcb=1&bgr=off&_bgr=high"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Shape != "landscape" || got.Design.Landscape == nil || !*got.Design.Landscape {
		t.Fatalf("not landscape: %+v", got)
	}
	if got.Design.ArtworkMode != ArtworkModeOriginal || got.Design.Vignette != VignetteDark {
		t.Fatalf("landscape values not read first: %+v", got.Design)
	}
}

func TestPostersPlusRejectsNonsenseAndHugeLinks(t *testing.T) {
	if _, err := readPostersPlusDesign(strings.NewReader("   ")); err == nil {
		t.Fatal("empty link accepted")
	}
	var b strings.Builder
	for i := range maxPostersPlusParams + 1 {
		fmt.Fprintf(&b, "p%d=1&", i)
	}
	if _, err := readPostersPlusDesign(strings.NewReader(b.String())); err == nil {
		t.Fatal("oversized link accepted")
	}
	got, err := readPostersPlusDesign(strings.NewReader("rdm=3&made_up_setting=1&BAD%20NAME=2"))
	if err != nil {
		t.Fatal(err)
	}
	if !hasPostersPlusRow(got, "made_up_setting", "skipped") {
		t.Fatalf("unknown setting not listed: %+v", got.Report)
	}
}

func TestPostersPlusImportRoute(t *testing.T) {
	r := chi.NewRouter()
	r.Post("/import/{format:ether|kometa|postersplus}", importStudioDesign)
	body := `{"text":"https://pp.example/poster?rdm=3&access_key=SECRET&share=1"}`
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/import/postersplus", strings.NewReader(body)))
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "SECRET") {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
	var out postersPlusImport
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Design.RatingLayout != RatingLayoutMinimalist {
		t.Fatalf("decode %v: %+v", err, out)
	}
}

// A black or metal plate shows nothing of the art, so a design may hold one and no
// part that takes a colour from the art. In 0.4.2 such a poster ended the server.
func TestPostersPlusPlatesWithoutArtColourAreDrawn(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	title := &core.Title{Key: core.MovieKey(42), Type: core.TypeMovie, Title: "Arrival", Year: 2026, Genres: []string{"Drama"}, Released: now.Add(-48 * time.Hour), PosterPath: "/image.png"}
	poster := makeTestPosterJPEG(t, 500, 750, color.RGBA{90, 60, 40, 255})
	const plain = "vignette_poster_color=false&vignette_poster_color_bottom=false&vignette_poster_color_top=false&sash_poster_color=false"
	for name, link := range map[string]string{
		"gold bar":     "rating_display_mode=4&bar_style=gold&sash_mode=hidden",
		"silver bar":   "rating_display_mode=4&bar_style=silver&sash_mode=hidden",
		"black bar":    "rating_display_mode=4&bar_style=pure_black&sash_mode=hidden",
		"gold notch":   "rating_display_mode=0&sash_mode=notch&sash_badge_style=gold",
		"silver notch": "rating_display_mode=0&sash_mode=notch&sash_badge_style=silver",
		"black notch":  "rating_display_mode=0&sash_mode=notch&sash_badge_style=black",
	} {
		for _, once := range []string{"", "shade"} { // the glass of a plate that was frosted before stays in the design
			got, err := readPostersPlusDesign(strings.NewReader(plain + "&" + link))
			if err != nil {
				t.Fatal(name, err)
			}
			layers := got.Design.Layers
			if layers.usesArtColor() {
				t.Fatalf("%s: the design takes a colour from the art, so this proves nothing", name)
			}
			glass := &Glass{Tone: once, Opacity: .8}
			switch {
			case layers.Notch != nil && once != "":
				layers.Notch.Glass = glass
			case layers.Notch == nil && once != "":
				layers.Info.Plate.Glass = glass
			}
			s := New(store.OpenTest(t), Options{
				Now:    func() time.Time { return now },
				Images: &studioFakeImages{poster: poster},
				Variants: func(context.Context, *core.Title, string) (Artwork, error) {
					return Artwork{Posters: []Variant{{Path: "/textless.jpg"}}}, nil // a printed title gets no plate
				},
				Facts: func(context.Context, *core.User, *core.Title) Facts {
					return Facts{LastChance: now.Add(48 * time.Hour)}
				},
			})
			defer s.Close()
			cfg := normalizeSettings(ApplyOverride(Settings{Enabled: true}, got.Design))
			preview := context.WithValue(t.Context(), previewSettingsKey{}, cfg)
			if _, _, err := s.Poster(context.WithValue(preview, canvasPreviewKey{}, &canvasPreview{}), nil, title, "en"); err != nil {
				t.Errorf("%s %s: previewed: %v", name, once, err)
			}
			if err := s.SaveSettings(t.Context(), cfg); err != nil {
				t.Fatal(name, err)
			}
			if out, _, err := s.Poster(t.Context(), nil, title, "en"); err != nil || len(out) == 0 {
				t.Errorf("%s %s: drawn: %v", name, once, err)
			}
		}
	}
}

func hasPostersPlusRow(got postersPlusImport, name, status string) bool {
	for _, row := range got.Report {
		if row.Name == name && row.Status == status {
			return true
		}
	}
	return false
}
