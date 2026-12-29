package livetv

import (
	"cmp"
	"context"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/transcode"
)

// Only a silence that a viewer notices counts, never the pauses of a provider that sends in
// bursts, and a play has to be free of them for half an hour to clear the ones before it.
func TestWhichSilencesCount(t *testing.T) {
	for _, tc := range []struct {
		name          string
		burst         time.Duration // of programme, every so many seconds
		silences      []string      // when, how long
		minutes       int
		before, after int
		again         bool
	}{
		{name: "steady", burst: 500 * time.Millisecond, minutes: 10},
		{name: "bursts of 2 s", burst: 2 * time.Second, minutes: 10},
		{name: "bursts of 6 s", burst: 6 * time.Second, minutes: 10},
		{name: "bursts of 10 s", burst: 10 * time.Second, minutes: 10},
		{name: "one short pause", burst: 500 * time.Millisecond, silences: []string{"60s 2s"}, minutes: 10},
		{name: "while it opens", burst: 500 * time.Millisecond, silences: []string{"5s 7s"}, minutes: 10},
		{name: "one", burst: 500 * time.Millisecond, silences: []string{"60s 7s"}, minutes: 10, after: 1},
		{name: "one in each of two plays", burst: 500 * time.Millisecond, silences: []string{"60s 7s"}, minutes: 10, before: 1, after: 2},
		{name: "two within ten minutes", burst: 2 * time.Second, silences: []string{"60s 7s", "5m 12s"}, minutes: 20, after: 2, again: true},
		{name: "one with a few pictures in it", burst: 500 * time.Millisecond, silences: []string{"60s 5s", "68s 7s"}, minutes: 10, after: 1},
		{name: "two far apart", burst: 500 * time.Millisecond, silences: []string{"60s 7s", "15m 7s"}, minutes: 20, after: 1},
		{name: "none for 29 minutes", burst: 500 * time.Millisecond, minutes: 29, before: 2, after: 2},
		{name: "none for 31 minutes", burst: 500 * time.Millisecond, minutes: 31, before: 2},
		{name: "bursts of 6 s for 31 minutes", burst: 6 * time.Second, minutes: 31, before: 2},
		{name: "none for 31 minutes after one", burst: 500 * time.Millisecond, silences: []string{"5m 7s"}, minutes: 37},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testService(t, Options{})
			src := StreamSource{ID: "src"}
			for range tc.before {
				s.noteUnsound("c", src, silentTimes, true)
			}
			var w silenceWatch
			began := time.Now()
			until, last, next := began, began, began
			var again bool
			for now := began; now.Sub(began) < time.Duration(tc.minutes)*time.Minute; now = now.Add(100 * time.Millisecond) {
				quiet := false
				for _, silence := range tc.silences {
					at, long, _ := strings.Cut(silence, " ")
					from, _ := time.ParseDuration(at)
					length, _ := time.ParseDuration(long)
					quiet = quiet || now.Sub(began) >= from && now.Sub(began) < from+length
				}
				if !quiet && !now.Before(next) {
					until, last, next = later(until, now).Add(tc.burst), now, now.Add(tc.burst)
				}
				if w.seen("src", now.Sub(until), UpstreamHealth{Kind: "ts", DataAge: now.Sub(last)}, now) {
					again = w.count(s, "c", src, now) || again
				}
				w.clear(s, "c", src, now)
			}
			if h, _ := s.sourceHistory("c", src); len(h.Unsound.Silent) != tc.after || again != tc.again {
				t.Errorf("%d silences are remembered, want %d; asked for the shared encoder %t, want %t", len(h.Unsound.Silent), tc.after, again, tc.again)
			}
		})
	}
}

// silentProvider sends a channel as it is recorded and, on each connection, nothing in the
// seconds that quiet names. What it left out it never sends.
func silentProvider(t *testing.T, quiet func(second int) bool, args ...string) *httptest.Server {
	t.Helper()
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not installed")
	}
	const seconds, slices = 100, 5
	whole, err := exec.CommandContext(t.Context(), ffmpeg, append(append([]string{"-hide_banner", "-v", "error",
		"-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25", "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000", "-t", "100"}, args...),
		"-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "96k", "-ac", "2", "-muxrate", "1500k", "-f", "mpegts", "pipe:1")...).Output()
	if err != nil {
		t.Skipf("this ffmpeg can't make the stream: %v", err)
	}
	piece := func(i int) []byte {
		packets := len(whole) / tsPacket
		return whole[i*packets/(seconds*slices)*tsPacket : (i+1)*packets/(seconds*slices)*tsPacket]
	}
	// One clock for all connections: whoever connects again in a silence gets nothing either.
	var mu sync.Mutex
	var began time.Time
	open := 0
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if began.IsZero() || open == 0 && time.Since(began) > 50*time.Second {
			began = time.Now().Add(-2 * time.Second)
		}
		open++
		from := began
		mu.Unlock()
		defer func() { mu.Lock(); open--; mu.Unlock() }()
		now := func() int { return int(time.Since(from) * slices / time.Second) }
		w.Header().Set("Content-Type", "video/mp2t")
		w.(http.Flusher).Flush()
		tick := time.NewTicker(time.Second / slices)
		defer tick.Stop()
		for i := max(0, now()-2*slices); i < seconds*slices; i++ {
			for i > now() {
				select {
				case <-r.Context().Done():
					return
				case <-tick.C:
				}
			}
			if quiet(i/slices) || quiet(now()/slices) {
				continue
			}
			_, _ = w.Write(piece(i))
			w.(http.Flusher).Flush()
		}
		<-r.Context().Done()
	}))
	t.Cleanup(func() { up.CloseClientConnections(); up.Close() })
	return up
}

// A provider that stops sending twice within minutes: the copy in a transport stream goes to
// the shared encoder, and the next start of either kind begins there. After one play of half
// an hour without it, a day, or where the owner wants copies first, the channel is copied.
func TestAChannelThatFallsSilentTwiceIsConverted(t *testing.T) {
	for _, tc := range []struct{ name, container, codec string }{
		{"H.264 in a transport stream", "mpegts", "libx264"},
		{"HEVC in MP4", "fmp4", "libx265"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			args := []string{"-c:v", tc.codec, "-preset", "ultrafast", "-g", "50", "-b:v", "800k"}
			if tc.codec == "libx265" {
				args = append(args, "-x265-params", "keyint=50:min-keyint=50:scenecut=0:repeat-headers=1:log-level=none")
			}
			up := silentProvider(t, func(second int) bool { return second >= 18 && second < 25 || second >= 42 && second < 49 }, args...)
			var later atomic.Int64
			m := oneEncoder(t)
			s := testService(t, Options{HTTPClient: up.Client(), Transcoder: m, Now: func() time.Time { return time.Now().Add(time.Duration(later.Load())) }})
			c, err := s.SaveChannel(t.Context(), Channel{Name: "One", Number: "1", Kind: "iptv", Enabled: true, StreamURL: up.URL + "/one.ts"})
			if err != nil {
				t.Fatal(err)
			}
			if err := normalizeStreamSources(&c); err != nil {
				t.Fatal(err)
			}
			u := &core.User{ID: 1, IsOwner: true}
			start := func() (copied *relayProducer, ss *session, stop func()) {
				t.Helper()
				info, err := s.Tune(t.Context(), u, c.ID, core.ClientCaps{ClientID: "tv", Protocol: "vela", VideoCodecs: []string{"h264", "hevc"}, AudioCodecs: []string{"aac"}, HLSContainers: []string{tc.container}})
				if err != nil {
					t.Fatal(err)
				}
				ss, err = s.getSession(t.Context(), info.ID, u)
				if err != nil {
					t.Fatal(err)
				}
				ss.mu.Lock()
				defer ss.mu.Unlock()
				stop = func() { s.Stop(context.Background(), info.ID, u) }
				if ss.broadcast == nil {
					copied = ss.owned.relay
				}
				return copied, ss, stop
			}
			remembered := func() int {
				h, _ := s.sourceHistory(c.ID, c.StreamSources[0])
				return len(h.Unsound.Silent)
			}
			p, watched, stop := start()
			if p == nil {
				t.Fatal("the channel does not start as a copy")
			}
			shared := func() bool { p.mu.Lock(); defer p.mu.Unlock(); return p.steady != nil }
			began, handed, longest := time.Now(), time.Duration(0), time.Duration(0)
			for time.Since(began) < 58*time.Second && !(shared() && remembered() == 2) {
				if since := time.Since(began); since > 38*time.Second && since < 39*time.Second && (remembered() != 1 || shared()) {
					t.Fatalf("after one silence %d are remembered, on the shared encoder %t", remembered(), shared())
				}
				s.touchMedia(watched) // the app goes on reading
				p.tl.mu.Lock()
				for _, piece := range p.tl.window {
					longest = max(longest, piece.dur)
				}
				p.tl.mu.Unlock()
				time.Sleep(50 * time.Millisecond)
			}
			handed = time.Since(began)
			if remembered() != 2 || shared() != (tc.container == "mpegts") {
				t.Fatalf("%d silences are remembered, on the shared encoder %t", remembered(), shared())
			}
			t.Logf("on the shared encoder %t after %.1f s, %d reconnect pieces", shared(), handed.Seconds(), func() int64 { p.tl.mu.Lock(); defer p.tl.mu.Unlock(); return int64(p.tl.slateSegments) }())
			if longest > 5*time.Second {
				t.Errorf("a piece of %v holds the silence once more", longest)
			}
			stop()

			if p, _, stop = start(); p != nil {
				t.Fatal("the next start is a copy")
			}
			stop()
			busy, err := m.ReserveChannelEncoder(t.Context(), transcode.ChannelWork{Codec: "h264", Height: 720, FPSNum: 25, FPSDen: 1}, "")
			if err != nil {
				t.Fatal(err)
			}
			if p, _, stop = start(); p == nil {
				t.Fatal("no encoder is free, and the channel is not copied")
			}
			stop()
			busy.Release()
			later.Store(int64(unsoundFor))
			if p, _, stop = start(); p == nil {
				t.Fatal("a day later the channel is not copied again")
			}
			stop()
		})
	}
}

// While the viewer of a copy has nothing left to see, a provider that sends in bursts, and so
// has a long time to be late, is left for a backup at once. One backup that sends nothing
// either doesn't end the search, and the silence says nothing of a channel that had another.
func TestASilentCopyGoesOnToTheSecondBackup(t *testing.T) {
	video := []string{"-c:v", "libx264", "-preset", "ultrafast", "-g", "50", "-b:v", "800k"}
	first := silentProvider(t, func(second int) bool { return second >= 18 }, video...)
	good := silentProvider(t, func(int) bool { return false }, video...)
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(func() { dead.CloseClientConnections(); dead.Close() })
	s := testService(t, Options{HTTPClient: &http.Client{}, Transcoder: oneEncoder(t)})
	c, err := s.SaveChannel(t.Context(), Channel{Name: "One", Number: "1", Kind: "iptv", Enabled: true, OwnerStreamSources: true, StreamSources: []StreamSource{
		{ID: "first", URL: first.URL + "/one.ts", Enabled: true}, {ID: "dead", URL: dead.URL + "/two.ts", Enabled: true, Priority: 1}, {ID: "good", URL: good.URL + "/three.ts", Enabled: true, Priority: 2}}})
	if err != nil {
		t.Fatal(err)
	}
	u := &core.User{ID: 1, IsOwner: true}
	info, err := s.Tune(t.Context(), u, c.ID, core.ClientCaps{ClientID: "tv", Protocol: "vela", VideoCodecs: []string{"h264"}, AudioCodecs: []string{"aac"}, HLSContainers: []string{"mpegts"}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop(context.Background(), info.ID, u)
	ss, err := s.getSession(t.Context(), info.ID, u)
	if err != nil {
		t.Fatal(err)
	}
	if ss.owned == nil || ss.owned.relay == nil {
		t.Fatalf("no copy of its own: shared %t, input %q", ss.broadcast != nil, ss.inputSource.ID)
	}
	p := ss.owned.relay
	var line *upstreamTap
	s.inputRelay.health.Range(func(_, v any) bool {
		g := v.(*inputGrant)
		g.mu.Lock()
		defer g.mu.Unlock()
		line = cmp.Or(line, g.tap)
		return line == nil
	})
	if line == nil {
		t.Fatal("no shared connection")
	}
	line.mu.Lock()
	line.rhythmGap, line.stallAfter = 2*tapStallMax/3, tapStallMax // as learnt from its bursts
	line.mu.Unlock()
	var silent, left time.Time
	for began := time.Now(); ; time.Sleep(20 * time.Millisecond) {
		s.touchMedia(ss)
		input, dry := p.inputID(), p.tl.dry()
		if silent.IsZero() && time.Since(began) > 14*time.Second && dry > 0 {
			silent = time.Now()
		}
		if left.IsZero() && input != "first" {
			left = time.Now()
		}
		if input == "good" && dry < 0 {
			break
		}
		if time.Since(began) > 55*time.Second {
			t.Fatalf("still on %q, nothing new to see for %v", input, dry)
		}
	}
	t.Logf("left %.1f s after the last picture, on the second backup after %.1f s", left.Sub(silent).Seconds(), time.Since(silent).Seconds())
	if left.Sub(silent) > 5*time.Second {
		t.Errorf("waited %v for the silent input", left.Sub(silent))
	}
	if h, _ := s.sourceHistory(c.ID, c.StreamSources[0]); len(h.Unsound.Silent) != 0 {
		t.Error("a silence with a backup at hand counts against the copy")
	}
}
