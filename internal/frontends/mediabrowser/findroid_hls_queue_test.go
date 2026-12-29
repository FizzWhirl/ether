package mediabrowser

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/frontend/frontendtest"
	"github.com/braedonsaunders/ether/internal/frontend/kit/ids"
)

// D6, as a person sees it: a converted (HLS) episode is playing in
// Findroid; about ten seconds in the player asks PlaybackInfo for the
// previous and next episode to build its queue, and the playing
// episode stops with "Source error". Films, with no neighbours, go on.
// The neighbours must not retire the session being read; one of them
// opens only when the player actually reads it.
func TestConvertedEpisodeNeighboursDoNotStopIt(t *testing.T) {
	show := core.ShowKey(42)
	episodes := []frontend.Title{
		{Key: core.EpisodeKey(42, 1, 1), Type: core.TypeEpisode, Title: "One", ShowKey: show, Season: 1, Episode: 1},
		{Key: core.EpisodeKey(42, 1, 2), Type: core.TypeEpisode, Title: "Two", ShowKey: show, Season: 1, Episode: 2},
		{Key: core.EpisodeKey(42, 1, 3), Type: core.TypeEpisode, Title: "Three", ShowKey: show, Season: 1, Episode: 3},
	}
	byKey := map[frontend.RatingKey]frontend.Title{}
	for _, ep := range episodes {
		byKey[ep.Key] = ep
	}
	exp := frontendtest.Experience{
		ItemFunc: func(_ context.Context, req frontend.ItemRequest) (frontend.ItemDetail, error) {
			title, ok := byKey[req.Key]
			if !ok {
				return frontend.ItemDetail{}, frontend.ErrNotFound
			}
			return frontend.ItemDetail{Title: title}, nil
		},
		ChildrenFunc: func(_ context.Context, _ *frontend.Viewer, _ frontend.Device, parent frontend.RatingKey, q frontend.ItemQuery) (frontend.Page, error) {
			if parent != show {
				return frontend.Page{}, frontend.ErrNotFound
			}
			if q.AdjacentTo == 0 {
				return frontend.Page{Items: episodes, Total: len(episodes)}, nil
			}
			for n, ep := range episodes {
				if ep.Key != q.AdjacentTo {
					continue
				}
				from, to := max(0, n-1), min(len(episodes), n+2)
				return frontend.Page{Items: episodes[from:to], Total: to - from}, nil
			}
			return frontend.Page{}, frontend.ErrNotFound
		},
	}

	var live []frontend.Session
	planItems := map[string]frontend.RatingKey{}
	var planIntents []frontend.PlayIntent
	opened := 0
	broker := frontendtest.Sessions{
		PlanFunc: func(_ context.Context, req frontend.PlanRequest) (frontend.PlayPlan, error) {
			id := "plan-" + ids.RatingKeyGUID(req.Item)
			planItems[id] = req.Item
			planIntents = append(planIntents, req.Intent)
			return frontend.PlayPlan{
				ID: id, HLS: true, Transcoding: true, Estimated: req.Intent.Estimate,
				Decision: frontend.Decision{Kind: "transcode"},
				Media: frontend.MediaInfo{Container: "mkv", Duration: 40 * time.Minute, Streams: []frontend.StreamInfo{
					{Type: "video", Codec: "h264", Width: 1920, Height: 1080},
					{Type: "audio", Codec: "aac", Index: 1, Channels: 2},
				}},
			}, nil
		},
		OpenFunc: func(_ context.Context, req frontend.OpenRequest) (frontend.Session, error) {
			if len(live) != 0 && (planIntents[len(planIntents)-1].Queued || !planIntents[len(planIntents)-1].ViewerPlay) {
				t.Fatal("second slot or gapless handover requested")
			}
			opened++
			id := fmt.Sprintf("session-%d", opened)
			// One session per device, as the broker keeps it: an open
			// retires what the device had before.
			live = []frontend.Session{{ID: id, Item: planItems[req.PlanID], Protocol: "jellyfin", Device: req.Device, MediaPath: "/sessions/media/" + id + "/scoped/master.m3u8"}}
			return live[0], nil
		},
		SessionsFunc: func(context.Context, frontend.SessionAccess) ([]frontend.Session, error) { return live, nil },
		StartStreamFunc: func(_ context.Context, _ frontend.SessionAccess, id string, stream frontend.StreamRequest) (string, error) {
			if stream.Format != frontend.StreamHLS {
				t.Errorf("converted stream started as %v", stream.Format)
			}
			return "/sessions/media/" + id + "/scoped/master.m3u8", nil
		},
		ServeMediaFunc: func(w http.ResponseWriter, r *http.Request) {
			parts := strings.Split(r.URL.Path, "/")
			if len(parts) < 4 || len(live) == 0 || live[0].ID != parts[3] {
				http.NotFound(w, r) // a retired session answers nothing
				return
			}
			switch {
			case strings.HasSuffix(r.URL.Path, "master.m3u8"):
				_, _ = w.Write([]byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=400000\nbase/index.m3u8\n"))
			case strings.HasSuffix(r.URL.Path, "index.m3u8"):
				_, _ = w.Write([]byte("#EXTM3U\n#EXTINF:4,\n0.ts\n#EXTINF:4,\n1.ts\n#EXT-X-ENDLIST\n"))
			default:
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte("piece"))
			}
		},
	}
	host := frontend.Host{
		Identity: frontendtest.Identity{ResolveFunc: func(context.Context, string) (*frontend.Viewer, error) {
			return &frontend.Viewer{ID: 1}, nil
		}},
		Sessions: broker, Capabilities: frontendtest.Capabilities{}, Experience: exp, ClientIP: anonClientIP,
	}
	inst, err := (Jellyfin{MachineID: "test"}).Mount(context.Background(), host)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inst.Close(context.Background()) })

	const auth = `MediaBrowser Client="Findroid", Device="Phone", DeviceId="phone", Version="1.2.0", Token="grant"`
	playbackInfo := func(key frontend.RatingKey, extra string) (int, string) {
		t.Helper()
		body := `{"IsPlayback":true,` + extra + `"MaxStreamingBitrate":100000000,"DeviceProfile":{"Name":"Direct play all","MaxStreamingBitrate":40000000,"DirectPlayProfiles":[],"TranscodingProfiles":[]}}`
		r := httptest.NewRequest("POST", "/jellyfin/Items/"+ids.RatingKeyGUID(key)+"/PlaybackInfo", strings.NewReader(body))
		r.Header.Set("Authorization", auth)
		r.Header.Set("X-Test-IP", "192.0.2.1")
		w := httptest.NewRecorder()
		inst.Handler().ServeHTTP(w, r)
		var response struct {
			PlaySessionID string `json:"PlaySessionId"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &response)
		return w.Code, response.PlaySessionID
	}
	get := func(path string, withAuth bool) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest("GET", path, nil)
		if withAuth {
			r.Header.Set("Authorization", auth)
		}
		r.Header.Set("X-Test-IP", "192.0.2.1")
		w := httptest.NewRecorder()
		inst.Handler().ServeHTTP(w, r)
		return w
	}
	current, previous, next := episodes[1].Key, episodes[0].Key, episodes[2].Key

	if code, playID := playbackInfo(current, ""); code != 200 || playID != "session-1" {
		t.Fatalf("play current episode: %d, session %q", code, playID)
	}
	// The player is reading it: playlist, then a piece.
	if w := get("/jellyfin/Videos/"+ids.RatingKeyGUID(current)+"/master.m3u8?PlaySessionId=session-1", true); w.Code != 200 {
		t.Fatalf("current playlist = %d: %s", w.Code, w.Body.String())
	}
	if w := get("/sessions/media/session-1/scoped/base/0.ts", false); w.Code != http.StatusPartialContent {
		t.Fatalf("current piece = %d", w.Code)
	}

	// Ten seconds in, the player asks about both neighbours.
	for _, neighbour := range []frontend.RatingKey{previous, next} {
		if code, playID := playbackInfo(neighbour, ""); code != 200 || playID != "" {
			t.Fatalf("neighbour ask = %d, session %q; want no session opened", code, playID)
		}
	}
	if opened != 1 {
		t.Fatalf("neighbour asks opened %d sessions, want still 1", opened)
	}
	if w := get("/sessions/media/session-1/scoped/base/1.ts", false); w.Code != http.StatusPartialContent {
		t.Fatalf("current piece after neighbour asks = %d, want it still playing", w.Code)
	}

	probe := httptest.NewRequest("HEAD", "/jellyfin/Videos/"+ids.RatingKeyGUID(next)+"/master.m3u8", nil)
	probe.Header.Set("X-Test-IP", "192.0.2.1")
	inst.Handler().ServeHTTP(httptest.NewRecorder(), probe)
	if opened != 1 {
		t.Fatal("HEAD replaced the playing episode")
	}
	delete(byKey, next)
	if w := get("/jellyfin/Videos/"+ids.RatingKeyGUID(next)+"/master.m3u8", false); w.Code != 404 || opened != 1 {
		t.Fatalf("withdrawn episode: status=%d opened=%d", w.Code, opened)
	}
	byKey[next] = episodes[2]
	// Next, when actually pressed, opens then — an ordinary open, so the
	// episode left behind keeps its place and is not completed for it.
	if w := get("/jellyfin/Videos/"+ids.RatingKeyGUID(next)+"/master.m3u8", false); w.Code != 200 {
		t.Fatalf("next episode first read = %d: %s", w.Code, w.Body.String())
	}
	if opened != 2 || len(live) != 1 || live[0].Item != next {
		t.Fatalf("after next: opened=%d live=%v", opened, live)
	}
	if last := planIntents[len(planIntents)-1]; last.Queued || last.Estimate || !last.ViewerPlay {
		t.Fatalf("the read that opens next must be an ordinary play, intent=%+v", last)
	}
	// Previous likewise.
	if w := get("/jellyfin/Videos/"+ids.RatingKeyGUID(previous)+"/master.m3u8", false); w.Code != 200 {
		t.Fatalf("previous episode first read = %d: %s", w.Code, w.Body.String())
	}
	if opened != 3 || len(live) != 1 || live[0].Item != previous {
		t.Fatalf("after previous: opened=%d live=%v", opened, live)
	}
}

func TestPlaybackResourcesExcludeSideRequests(t *testing.T) {
	for _, resource := range []string{"text-2/index.m3u8", "text-2/0.vtt", "trickplay/index.m3u8", "thumb.jpg"} {
		if playbackResource(resource) {
			t.Errorf("%s counted as playback", resource)
		}
	}
}
