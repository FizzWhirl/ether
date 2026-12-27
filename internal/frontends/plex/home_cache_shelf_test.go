package plex

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/experience"
	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/frontends/plex/model"
	"github.com/braedonsaunders/ether/internal/store"
)

func TestHomeCacheShelfLinksAcrossDevices(t *testing.T) {
	f := newFixture(func(d *testServerDeps) {
		d.Recommender = &fakeRecommender{home: []core.Hub{{ID: "trending.week.movie", Title: "Alien Collection", Type: core.TypeMovie, Context: "hub.movie.trending", Promoted: true, Key: core.CollectionKey(8092), Items: []core.Title{fightClub}}}}
		cols := d.Collections.(*fakeCollections)
		cols.cols[core.CollectionKey(8092)] = core.Collection{Key: core.CollectionKey(8092), Title: "Fight Collection", Kind: "franchise", Type: core.TypeMovie, ChildCount: 1}
		cols.items[core.CollectionKey(8092)] = []core.Title{fightClub}
		d.HomeCache = &testHomeCache{Revision: func(context.Context, *core.User) (experience.HomeRevision, error) {
			return experience.HomeRevision{}, nil
		}}
	})
	defer f.srv.Close()
	hdr := func(client, device string) []string {
		return []string{"Accept", "application/json", "X-Plex-Token", ownerToken, "X-Plex-Client-Identifier", client, "X-Plex-Device-Name", device, "X-Plex-Product", "Plex for Apple TV", "X-Plex-Platform", "tvOS"}
	}
	a := f.get(t, "/hubs/promoted?count=12", hdr("living-room", "Living Room")...)
	b := f.get(t, "/hubs/promoted?count=12", hdr("bedroom", "Bedroom")...)
	if a.Code != 200 || b.Code != 200 {
		t.Fatalf("status %d %d", a.Code, b.Code)
	}
	var v struct {
		MediaContainer struct {
			Hub []struct {
				HubIdentifier string `json:"hubIdentifier"`
				Key           string `json:"key"`
				HubKey        string `json:"hubKey"`
			} `json:"Hub"`
		} `json:"MediaContainer"`
	}
	if err := json.Unmarshal(b.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, h := range v.MediaContainer.Hub {
		if !strings.Contains(h.Key, "etherShelf=") {
			continue
		}
		found = true
		for _, p := range []string{h.Key, h.HubKey} {
			other := f.get(t, p, hdr("bedroom", "Bedroom")...)
			if other.Code != 200 {
				t.Errorf("client served the cached Home cannot open its row %s: %d", p, other.Code)
			}
		}
	}
	if !found {
		t.Fatalf("no etherShelf row: %s", b.Body.String())
	}
}

// ownRowRecommender has a row of 40 films for each viewer: 101 to 140 for the first. The
// third film of every row is one that a child may not see, and the twentieth becomes one.
type ownRowRecommender struct {
	fakeRecommender
	changes *atomic.Int64
}

func (r *ownRowRecommender) film(viewer, n int64) core.Title {
	id, rating := viewer*100+n, "G"
	if n == 3 {
		id = 99
	}
	if n == 3 || n == 20 && r.changes.Load() > 0 {
		rating = "R"
	}
	return core.Title{Key: core.MovieKey(id), Type: core.TypeMovie, Title: fmt.Sprint("Film ", id), ContentRating: rating, Year: 2001, Released: fixedNow.AddDate(-20, 0, 0)}
}

func (r *ownRowRecommender) HomeHubs(_ context.Context, u *core.User, _ int) ([]core.Hub, error) {
	row := core.Hub{ID: "trending.week.movie", Title: "Trending", Type: core.TypeMovie, Context: "hub.movie.trending", Promoted: true}
	for n := range int64(40) {
		row.Items = append(row.Items, r.film(u.ID, n+1))
	}
	return []core.Hub{row}, nil
}

// A row on Home goes on for as long as that Home is shown, also when something changed since
// that Home doesn't mind. What it goes on with is the row of whoever asks, as of now.
func TestRowsOfAStoredHomeGoOn(t *testing.T) {
	kid := core.User{ID: 3, PlexID: 3003, Username: "kid", MaxContentRating: "PG"}
	for _, tc := range []struct {
		name           string
		viewer         core.User
		picture, title bool // what changes: the address of the viewer's picture, or some title
		restart        bool
	}{
		{name: "another picture", viewer: ownerUser, picture: true},
		{name: "another picture and a restart", viewer: ownerUser, picture: true, restart: true},
		{name: "a viewer with limits, another picture", viewer: kid, picture: true},
		{name: "a viewer with limits, a title changed", viewer: kid, title: true},
		{name: "a viewer with limits, a title changed and a restart", viewer: kid, title: true, restart: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := store.OpenPath(t.Context(), filepath.Join(t.TempDir(), "home.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			tc.viewer.Thumb = "https://plex.tv/users/1/avatar?c=1"
			kept := &keptPages{pages: map[string][]byte{}}
			users := map[string]core.User{"viewer": tc.viewer, "friend": friendUser, "kid": kid, "owner": ownerUser}
			var changes atomic.Int64
			rows := &ownRowRecommender{changes: &changes}
			start := func() *fixture {
				f := newFixture(func(d *testServerDeps) {
					d.DB, d.DisableEnrichment = db, true
					d.Recommender = rows
					catalog := d.Catalog.(*fakeCatalog)
					for _, user := range users {
						for n := range int64(40) {
							film := rows.film(user.ID, n+1)
							catalog.titles[film.Key] = film
						}
					}
					d.Catalog = batchCatalog{catalog, nil, nil, nil}
					setDepsAuth(d, &fakeAuth{users: maps.Clone(users)})
					d.HomeCache = &testHomeCache{Revision: func(context.Context, *core.User) (experience.HomeRevision, error) {
						n := changes.Load()
						return experience.HomeRevision{ScopedSectionHubs: true, Viewer: "1.1.1.1.1.1.1.0", Policy: n, MovieHubs: frontend.SectionHubRevision{Visibility: n}}, nil
					}}
				})
				f.srv.mutateHost(func(host *frontend.Host) {
					host.PersonalHomes = kept
					host.SavedPageInputs = func(context.Context, *frontend.Viewer) (string, string, error) { return "rights", "layout", nil }
				})
				return f
			}
			f := start()
			defer func() { f.srv.Close() }()
			ask := func(who, path string) model.MediaContainer {
				t.Helper()
				w := f.get(t, path, "Accept", "application/json", "X-Plex-Token", who)
				if w.Code != http.StatusOK {
					t.Errorf("%s asks for %s: %d", who, path, w.Code)
					return model.MediaContainer{}
				}
				return decodeShelfContainer(t, w.Body.Bytes())
			}
			row := func(who string) model.Hub {
				t.Helper()
				for _, hub := range ask(who, "/hubs/promoted?count=12").Hub {
					if hub.HubIdentifier == "trending.week.movie" {
						return hub
					}
				}
				t.Fatal("the row is not on Home")
				return model.Hub{}
			}
			goesOn := func(who string, viewer core.User, key string) {
				t.Helper()
				var own []string
				for n := range int64(40) {
					if film := rows.film(viewer.ID, n+1); film.ContentRating != "R" || viewer.MaxContentRating == "" {
						own = append(own, film.Key.String())
					}
				}
				for page, want := range map[string][]string{
					"&X-Plex-Container-Start=12&X-Plex-Container-Size=12": own[12:24],
					"&X-Plex-Container-Start=0&X-Plex-Container-Size=50":  own,
				} {
					var got []string
					for _, item := range ask(who, key+page).Metadata {
						got = append(got, item.RatingKey)
					}
					if !slices.Equal(got, want) {
						t.Errorf("%s gets with %s %v, want %v", who, page, got, want)
					}
				}
			}

			first := row("viewer")
			if len(first.Metadata) != 12 || !strings.Contains(first.Key, "etherShelf=") {
				t.Fatalf("%d titles, %s", len(first.Metadata), first.Key)
			}
			goesOn("viewer", tc.viewer, first.Key)
			homeQuiet(f.srv)
			waitShelfWrites(t, f.srv)

			if tc.picture {
				tc.viewer.Thumb = "https://plex.tv/users/1/avatar?c=2"
				users["viewer"] = tc.viewer
				f.srv.testAuth().users["viewer"] = tc.viewer
			}
			if tc.title {
				changes.Add(1)
				f.catalog.mu.Lock()
				for _, user := range users {
					film := rows.film(user.ID, 20)
					f.catalog.titles[film.Key] = film
				}
				f.catalog.mu.Unlock()
			}
			if tc.restart {
				f.srv.Close()
				f = start()
			}
			if again := row("viewer"); again.Key != first.Key {
				t.Fatalf("it is not the stored Home: %s, was %s", again.Key, first.Key)
			}
			goesOn("viewer", tc.viewer, first.Key)

			// Whoever else has the address gets their own row, and nothing of this one.
			goesOn("friend", friendUser, first.Key)
			if tc.viewer.ID != kid.ID {
				goesOn("kid", kid, first.Key)
			} else {
				goesOn("owner", ownerUser, first.Key)
			}
		})
	}
}
