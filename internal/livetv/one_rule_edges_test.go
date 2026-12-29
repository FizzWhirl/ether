package livetv

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/transcode"
)

// leftChannels starts channels for an app for lists that asks for nothing after that, and
// returns a later press of the same sign-in.
func leftChannels(t *testing.T, s *Service, names ...string) (context.Context, *deviceSwitch) {
	t.Helper()
	for _, name := range names {
		caps := iptvCaps("xtream", name)
		caps.App = "one"
		info, err := s.Tune(t.Context(), &core.User{ID: 1}, strictChannel(t, s, name), caps)
		if err != nil {
			t.Fatal(name, err)
		}
		s.mu.Lock()
		ss := s.sessions[info.ID]
		s.mu.Unlock()
		ss.mu.Lock()
		long := time.Now().Add(-time.Hour)
		ss.readyAt = long
		ss.heard.Store(&long)
		ss.mu.Unlock()
	}
	caps := iptvCaps("xtream", "next")
	caps.App = "one"
	ctx, tx := s.beginDeviceSwitch(t.Context(), 1, caps, "next")
	t.Cleanup(tx.abort)
	return ctx, tx
}

func (s *Service) channelsOpen() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.sessions) }

// A press that was given up ends nothing any more. Another sign-in ends nothing of this one.
func TestAPressThatIsOverEndsNothing(t *testing.T) {
	o, media := strictMedia(t)
	s := strictService(t, o, newStrictProvider(t, media, 3, http.StatusForbidden, 0), 3, false)
	_, tx := leftChannels(t, s, "C0")
	over, cancel := context.WithCancel(t.Context())
	cancel()
	if tx.endLeft(over, need{}) || s.channelsOpen() != 1 {
		t.Error("a press that was given up ended a channel")
	}
	tx.caps.App = "two"
	if tx.endLeft(t.Context(), need{}) || s.channelsOpen() != 1 {
		t.Error("a press of another sign-in ended the channel")
	}
	tx.caps.App = "one"
	if !tx.endLeft(t.Context(), need{}) || s.channelsOpen() != 0 {
		t.Error("the press ended nothing")
	}
}

// Several inputs are tried at once for one press. Together they end one channel.
func TestInputsTriedAtOnceEndOneChannel(t *testing.T) {
	o, media := strictMedia(t)
	s := strictService(t, o, newStrictProvider(t, media, 4, http.StatusForbidden, 0), 4, false)
	ctx, _ := leftChannels(t, s, "C0", "C1", "C2", "C3")
	var at sync.WaitGroup
	var all sync.WaitGroup
	at.Add(1)
	var made atomic.Int32
	for range 4 {
		all.Go(func() {
			at.Wait()
			if s.makeRoom(ctx, need{}) {
				made.Add(1)
			}
		})
	}
	at.Done()
	all.Wait()
	if made.Load() != 1 || s.channelsOpen() != 3 {
		t.Errorf("%d inputs got a place, %d of four channels are left", made.Load(), s.channelsOpen())
	}
}

// Three inputs of one account find it full while a channel of the viewer may still be left.
func TestThreeInputsWaitForOneLine(t *testing.T) {
	o, media := strictMedia(t)
	p := newStrictProvider(t, media, 1, 458, 0)
	l := newListServer(t, o, p, "xtream", 0, 0, 0)
	c, err := l.s.Channel(t.Context(), strictChannel(t, l.s, "C1"))
	if err != nil {
		t.Fatal(err)
	}
	c.Transcode = true
	c.StreamSources = nil
	for _, path := range []string{"/1.ts", "/2.ts", "/3.ts"} {
		c.StreamSources = append(c.StreamSources, StreamSource{Name: path, URL: p.URL + path, Enabled: true, AuthSourceID: "p"})
	}
	if _, err := l.s.SaveChannel(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	l.television("C0", "index.m3u8").stop()
	if next := l.television("C1", "index.m3u8"); next.status != http.StatusOK {
		t.Errorf("%d %s", next.status, next.text)
	}
}

// The inputs of one press that find an account full share one wait.
func TestTheInputsOfAPressShareOneWait(t *testing.T) {
	o, media := strictMedia(t)
	s := strictService(t, o, newStrictProvider(t, media, 4, http.StatusForbidden, 0), 4, false)
	ctx, tx := leftChannels(t, s, "C0", "C1")
	var wait leaving
	var all sync.WaitGroup
	for range 4 {
		all.Go(func() {
			for range 50 {
				wait.worth(ctx, tx, need{})
			}
		})
	}
	all.Wait()
}

// An app reads a channel in one long answer and goes on with it in pieces.
func TestAnAppGoesOnInPieces(t *testing.T) {
	o, media := strictMedia(t)
	s := strictService(t, o, newStrictProvider(t, media, 1, http.StatusForbidden, 0), 1, false)
	caps := iptvCaps("m3u", "C0")
	caps.HLSContainers = []string{"mpegts"}
	info, err := s.Tune(t.Context(), &core.User{ID: 1}, strictChannel(t, s, "C0"), caps)
	if err != nil {
		t.Fatal(err)
	}
	reading, leave := context.WithCancel(t.Context())
	tv := &slowTelevision{ResponseRecorder: httptest.NewRecorder(), began: make(chan struct{}), goOn: make(chan struct{})}
	close(tv.goOn)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.ServeContinuous(tv, httptest.NewRequestWithContext(reading, http.MethodGet, "/stream.ts", nil), info.ID, &core.User{ID: 1})
	}()
	<-tv.began
	leave()
	<-done
	defer playsList(t.Context(), s, info.ID, 1)()
	sleepCtx(t.Context(), leftFor+2*time.Second)
	if !s.Running(info.ID) {
		t.Error("the channel ended while its app went on reading it")
	}
}

// Channels of an account keep ending. Whoever waits for its line asks for it all the same.
func TestClosingsPutATurnOffOnlyForAWhile(t *testing.T) {
	s := testService(t, Options{})
	taps := &s.inputRelay.taps
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	go func() {
		for ctx.Err() == nil {
			taps.noteProviderRelease("p", false, time.Now())
			time.Sleep(lineNoticed / 4)
		}
	}()
	since := time.Now()
	if _, err := s.awaitTurn(ctx, Channel{ID: "c", SourceID: "p"}, StreamSource{ID: "c"}, lineTurn{since: since, at: since.Add(lineNoticed), err: ErrProviderBusy}); err != nil {
		t.Error("its turn never came:", err)
	}
}

// "Too many requests" says nothing of a channel.
func TestTooManyRequestsIsNoFaultOfTheChannel(t *testing.T) {
	o, media := strictMedia(t)
	for _, convert := range []bool{false, true} {
		p := newStrictProvider(t, media, 0, http.StatusTooManyRequests, 0)
		s := strictService(t, o, p, 0, convert)
		id := strictChannel(t, s, "C0")
		if _, err := s.Tune(t.Context(), &core.User{ID: 1}, id, strictCaps); err == nil {
			t.Fatal("it plays")
		}
		c, err := s.Channel(t.Context(), id)
		if err == nil {
			err = normalizeStreamSources(&c)
		}
		if err != nil {
			t.Fatal(err)
		}
		s.sourceMu.Lock()
		h := s.sourceHealth[sourceHealthKey(id, c.StreamSources[0])]
		s.sourceMu.Unlock()
		if h.Failures != 0 || !h.RetryAfter.IsZero() {
			t.Errorf("converted=%t: noted as a fault of the channel: %+v", convert, h)
		}
	}
}

// The session of a converted recording ends. Its converting place stays its own, though a
// film asks for one all the time, and its next session takes it over.
func TestAConvertedRecordingKeepsItsPlaceInBetween(t *testing.T) {
	media, stream := strictMedia(t)
	mockDVRFreeSpace(t)
	_, ffmpeg := steadyBridgeTestManager(t)
	ffprobe, _ := exec.LookPath("ffprobe")
	m, err := transcode.New(config.Transcode{FFmpegPath: ffmpeg, FFprobePath: ffprobe, MaxTranscodes: 1, TempDir: t.TempDir()}, slog.New(slog.DiscardHandler), transcode.WithoutHWDetection())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	media.Transcoder = m
	dir := t.TempDir()
	o := media
	owner := &core.User{ID: 1, IsOwner: true}
	o.DVR = func() DVRSettings { return DVRSettings{Dir: dir} }
	o.InputUser = func(context.Context) (*core.User, error) { return owner, nil }
	s := strictService(t, o, newStrictProvider(t, stream, 2, http.StatusForbidden, 0), 2, true)
	written, recording := recordsNow(t, s, "C1")
	films, end := context.WithCancel(t.Context())
	var got atomic.Int32
	var film sync.WaitGroup
	for range 4 {
		film.Go(func() {
			for films.Err() == nil {
				if grant, err := m.ReserveChannelEncoder(films, transcode.ChannelWork{Codec: "h264", Height: 72, WorkingHeight: 72, FPSNum: 25, FPSDen: 1}, ""); err == nil {
					got.Add(1)
					grant.Release()
				}
			}
		})
	}
	for range 3 {
		id := recording()
		if err := s.Stop(t.Context(), id, owner); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "its next session", func() bool { now := recording(); return now != "" && now != id })
		size := written()
		waitFor(t, "the recording goes on", func() bool { return written() > size })
	}
	end()
	film.Wait()
	if n := got.Load(); n != 0 {
		t.Errorf("a film got the only converting place %d times", n)
	}
}

// A converter that was told to end hangs. It holds up nobody for good.
func TestAConverterThatHangsHoldsUpNobody(t *testing.T) {
	s := testService(t, Options{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b := &broadcast{ctx: ctx, cancel: cancel, logger: slog.New(slog.DiscardHandler), hadViewer: true}
	b.wg.Add(1)
	defer b.wg.Done()
	key := broadcastKey{}
	s.broadcasts.mu.Lock()
	s.broadcasts.outputs = map[broadcastKey]*broadcast{key: b}
	s.broadcasts.mu.Unlock()
	made := make(chan bool, 2)
	for range 2 {
		go func() { made <- s.broadcasts.yieldIdleForCapacity(context.Background(), nil) }()
	}
	for range 2 {
		select {
		case got := <-made:
			if got {
				t.Error("a converter that hangs gave its place")
			}
		case <-time.After(time.Minute):
			t.Fatal("a start waits for a converter that hangs")
		}
	}
}

// The session of a recording ends. Its sign-in of a pool stays taken for every server, until
// the recording goes on with another one or is over.
func TestARecordingKeepsItsSignIn(t *testing.T) {
	s := testService(t, Options{})
	src := Source{ID: "pool", Name: "Provider", LoginPool: true, Auth: &SourceAuth{Type: "xtream", Server: "http://provider.test", Username: "first", Password: "secret"}, Account: &ProviderAccount{Status: "Active", MaxConnections: 1}}
	e := authEntry{pool: &src, limit: 1, at: time.Now()}
	l, err := s.leaseLoginFor(t.Context(), e, "pool", "http://provider.test/live/first/secret/1.ts", nil, "one")
	if err != nil || l == nil {
		t.Fatal(l, err)
	}
	g := &inputGrant{histChannel: "c"}
	s.loginPool.mu.Lock()
	l.grants[g] = struct{}{}
	s.loginPool.mu.Unlock()
	r := &dvrRecorder{d: &dvrRuntime{s: s}}
	taken := func() (n int) {
		if err := s.o.DB.QueryRow(`SELECT COUNT(*) FROM livetv_login_slots`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	r.keepLogin("pool", "c")
	s.releaseLogin(l)
	if n := taken(); n != 1 {
		t.Errorf("%d places are taken while the recording has no session", n)
	}
	again, err := s.leaseLoginFor(context.WithValue(t.Context(), dvrTuneKey{}, r), e, "pool", "http://provider.test/live/first/secret/1.ts", nil, "one")
	if err != nil || again != l {
		t.Fatalf("its next session got another sign-in: %v", err)
	}
	r.dropLogin("")
	if n := taken(); n != 1 {
		t.Errorf("%d places are taken by its next session", n)
	}
	s.releaseLogin(again)
	if n := taken(); n != 0 {
		t.Errorf("%d places are taken after it", n)
	}
}
