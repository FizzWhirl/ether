package livetv

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

func (p *strictProvider) endings(paths ...string) (n int) {
	for _, path := range paths {
		_, ended := p.count(path)
		n += ended
	}
	return n
}

// A press that finds its viewer's limit reached and the lines taken ends one channel for
// both, though two were left.
func TestAPressEndsOneChannelForEverythingItLacks(t *testing.T) {
	o, media := strictMedia(t)
	for _, protocol := range []core.Protocol{"m3u", "xtream"} {
		for _, known := range []int{0, 2} {
			t.Run(fmt.Sprintf("%s/known=%d", protocol, known), func(t *testing.T) {
				t.Parallel()
				p := newStrictProvider(t, media, 2, http.StatusForbidden, 0)
				l := newListServer(t, o, p, protocol, known, 2, 0)
				for _, channel := range []string{"C0", "C1"} {
					l.television(channel, "index.m3u8").stop()
				}
				if tv := l.television("C2", "index.m3u8"); tv.status != http.StatusOK || !tv.plays(t) {
					t.Fatal(tv.status, tv.text)
				}
				if n := p.endings("/0.ts", "/1.ts"); n != 1 {
					t.Errorf("%d channels ended", n)
				}
			})
		}
	}
}

// The provider lets fewer in than the owner has stated, and the app closes its old channel
// a moment after the press.
func TestALineThatWasOnlySupposedToBeFree(t *testing.T) {
	o, media := strictMedia(t)
	for _, protocol := range []core.Protocol{"m3u", "xtream"} {
		t.Run(string(protocol), func(t *testing.T) {
			t.Parallel()
			l := newListServer(t, o, newStrictProvider(t, media, 1, http.StatusForbidden, 0), protocol, 2, 0, 0)
			old := l.television("C0", "stream.ts")
			time.AfterFunc(300*time.Millisecond, old.stop)
			if tv := l.television("C1", "stream.ts"); tv.status != http.StatusOK {
				t.Error(tv.status, tv.text)
			}
		})
	}
}

// The provider drops one of two televisions in the second a third one starts. The one that
// was dropped is still watched, and goes on.
func TestATelevisionThatWasDroppedComesBack(t *testing.T) {
	o, media := strictMedia(t)
	for _, protocol := range []core.Protocol{"m3u", "xtream"} {
		t.Run(string(protocol), func(t *testing.T) {
			t.Parallel()
			p := newStrictProvider(t, media, 2, http.StatusForbidden, 0)
			drop := make(chan struct{})
			p.act = func(path string, nth int) string {
				select {
				case <-drop:
					if path == "/0.ts" && nth == 1 {
						return "cut"
					}
				default:
				}
				return ""
			}
			l := newListServer(t, o, p, protocol, 2, 2, 0)
			one, two := l.television("C0", "stream.ts"), l.television("C1", "stream.ts")
			close(drop)
			if third := l.television("C2", "stream.ts"); third.status == http.StatusOK {
				t.Error("a third television plays")
			}
			until(t, "the provider is asked for the channel again", func() bool { asked, _ := p.count("/0.ts"); return asked > 1 })
			if !one.plays(t) || !two.plays(t) {
				t.Error("a television that was watched ended")
			}
		})
	}
}

// One line, and nobody told Ether so. Somebody goes on to a third channel before the
// provider has noticed the end of the first: the turns belong to the last one that closed.
func TestTheTurnsBelongToTheLastClose(t *testing.T) {
	o, media := strictMedia(t)
	for _, status := range []int{http.StatusForbidden, http.StatusOK} { // 200 with a text instead of a picture
		for _, app := range listApps {
			t.Run(fmt.Sprintf("%d/%s/%s", status, app.protocol, app.ending), func(t *testing.T) {
				t.Parallel()
				p := newStrictProvider(t, media, 1, status, 2*time.Second)
				l := newListServer(t, o, p, app.protocol, 0, 0, 0)
				for n, channel := range []string{"C0", "C1", "C2"} {
					tv := l.television(channel, app.ending)
					t.Logf("%s after %s", channel, tv.took.Round(100*time.Millisecond))
					if tv.status != http.StatusOK {
						t.Fatal(n, tv.status, tv.text)
					}
					if n == 1 {
						sleepCtx(t.Context(), 3*time.Second)
					}
					tv.stop()
				}
			})
		}
	}
}

// Two presses at once, and one channel that was left: one of them plays, and the other
// reads why it can't.
func TestTwoPressesAndOneChannelThatWasLeft(t *testing.T) {
	o, media := strictMedia(t)
	for _, protocol := range []core.Protocol{"m3u", "xtream"} {
		for _, limit := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s/limit=%d", protocol, limit), func(t *testing.T) {
				t.Parallel()
				l := newListServer(t, o, newStrictProvider(t, media, 1, http.StatusForbidden, 0), protocol, 1, limit, 0)
				l.television("C0", "index.m3u8").stop()
				both := make(chan *television, 2)
				for _, channel := range []string{"C1", "C2"} {
					go func() { both <- l.television(channel, "index.m3u8") }()
				}
				one, two := <-both, <-both
				if one.status != http.StatusOK {
					one, two = two, one
				}
				if one.status != http.StatusOK || !one.plays(t) || two.status != http.StatusServiceUnavailable || two.text == "" {
					t.Errorf("%d %q, %d %q", one.status, one.text, two.status, two.text)
				}
				t.Logf("%d %q", two.status, two.text)
			})
		}
	}
}

// Of two that wait for the line of somebody else, one wants a channel that is refused
// whatever is free. The other one plays once there is a line, and neither channel has
// failed for it.
func TestARefusedChannelHoldsUpNobodyWhoWaits(t *testing.T) {
	o, media := strictMedia(t)
	p := newStrictProvider(t, media, 1, http.StatusForbidden, 0)
	s := strictService(t, o, p, 0, false)
	other, err := s.Tune(t.Context(), &core.User{ID: 2}, strictChannel(t, s, "C8"), core.ClientCaps{ClientID: "bedroom", HLSContainers: []string{"mpegts"}})
	if err != nil {
		t.Fatal(err)
	}
	watchContinuously(t, s, other.ID, 2)
	channels := []Channel{}
	for _, name := range []string{"C7", "C1"} {
		c, err := s.Channel(t.Context(), strictChannel(t, s, name))
		if err == nil {
			err = normalizeStreamSources(&c)
		}
		if err != nil {
			t.Fatal(err)
		}
		s.recordSourceHealth(c.ID, c.StreamSources[0], nil, true) // it has played before
		channels = append(channels, c)
	}
	p.mu.Lock()
	p.gone = map[string]bool{"/7.ts": true}
	p.mu.Unlock()
	refused := make(chan error, 1)
	go func() {
		_, err := s.Tune(t.Context(), &core.User{ID: 1}, channels[0].ID, strictCaps)
		refused <- err
	}()
	until(t, "the provider refuses it", func() bool { asked, _ := p.count("/7.ts"); return asked > 0 })
	go func() {
		until(t, "a refusal", func() bool { asked, _ := p.count("/1.ts"); return asked > 0 || p.endings("/8.ts") > 0 })
		_ = s.Stop(t.Context(), other.ID, &core.User{ID: 2})
	}()
	if _, err := s.Tune(t.Context(), &core.User{ID: 3}, channels[1].ID, strictCaps); err != nil {
		t.Error("the channel that has a line:", err)
	}
	if err := <-refused; err == nil {
		t.Error("a picture of a channel that is refused")
	}
	for _, c := range channels {
		if n := s.sourceStatus(c.ID, c.StreamSources[0]).Failures; n != 0 {
			t.Errorf("%s has failed %d times", c.Name, n)
		}
	}
}

// The first address of a channel can't be resolved. The turn it had goes to the next
// address of the same start.
func TestAnAddressThatCannotBeResolvedGivesItsTurnOn(t *testing.T) {
	o, media := strictMedia(t)
	p := newStrictProvider(t, media, 1, http.StatusForbidden, time.Second)
	s := strictService(t, o, p, 0, false)
	inner := s.o.HTTPClient.Transport
	s.o.HTTPClient.Transport = lifecycleTransport(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Hostname(), ".invalid") {
			return nil, &net.DNSError{Err: "no such host", Name: r.URL.Hostname(), IsNotFound: true}
		}
		return inner.RoundTrip(r)
	})
	c, err := s.Channel(t.Context(), strictChannel(t, s, "C1"))
	if err == nil {
		err = normalizeStreamSources(&c)
	}
	if err != nil {
		t.Fatal(err)
	}
	lost := c.StreamSources[0]
	lost.ID, lost.Name, lost.URL, lost.AuthSourceID = "lost", "Lost", "http://lost.invalid/1.ts", "p"
	c.StreamSources = append([]StreamSource{lost}, c.StreamSources...)
	if _, err := s.SaveChannel(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"C0", "C1", "C0", "C1"} {
		began := time.Now()
		if _, err := s.Tune(t.Context(), &core.User{ID: 1}, strictChannel(t, s, name), strictCaps); err != nil {
			t.Fatal(name, err)
		}
		t.Logf("%s after %s", name, time.Since(began).Round(100*time.Millisecond))
	}
}

// The last piece of the old channel is still on its way when somebody presses the next one,
// where one stream is allowed. The start waits for it and plays.
func TestAPressWhileTheLastPieceIsOnItsWay(t *testing.T) {
	o, media := strictMedia(t)
	for _, protocol := range []core.Protocol{"xtream", "m3u"} {
		t.Run(string(protocol), func(t *testing.T) {
			t.Parallel()
			o := o
			o.StreamLimit = func(*core.User) int { return 1 }
			s := strictService(t, o, newStrictProvider(t, media, 1, http.StatusForbidden, 0), 1, false)
			old, err := s.Tune(t.Context(), &core.User{ID: 1}, strictChannel(t, s, "C0"), iptvCaps(protocol, "0"))
			if err != nil {
				t.Fatal(err)
			}
			list := httptest.NewRecorder()
			s.ServePlaylist(list, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/index.m3u8", nil), old.ID, &core.User{ID: 1})
			name, n := strings.TrimSpace(list.Body.String()), 0
			if _, err := fmt.Sscanf(name[strings.LastIndex(name, "/")+1:], "%d", &n); err != nil {
				t.Fatal(err, name)
			}
			tv := &slowTelevision{ResponseRecorder: httptest.NewRecorder(), began: make(chan struct{}), goOn: make(chan struct{})}
			go s.ServeRelaySegment(tv, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/piece", nil), old.ID, n, &core.User{ID: 1})
			<-tv.began
			time.AfterFunc(500*time.Millisecond, func() { close(tv.goOn) })
			if _, err := s.Tune(t.Context(), &core.User{ID: 1}, strictChannel(t, s, "C1"), iptvCaps(protocol, "1")); err != nil {
				t.Error(err)
			}
		})
	}
}

// Somebody watches the channel they are recording, and their television takes nothing for a
// while. That is not the recording's trouble.
func TestAViewerWhoHangsHoldsUpNoRecording(t *testing.T) {
	media, stream := strictMedia(t)
	mockDVRFreeSpace(t)
	p := newStrictProvider(t, stream, 1, http.StatusForbidden, 0)
	dir, owner := t.TempDir(), &core.User{ID: 1, IsOwner: true, StreamLimit: 1}
	o := media
	o.Playback = &oneStream{fakePlayback: &fakePlayback{}}
	o.DVR = func() DVRSettings { return DVRSettings{Dir: dir} }
	o.InputUser = func(context.Context) (*core.User, error) { return owner, nil }
	s := strictService(t, o, p, 1, false)
	written, recording := recordsNow(t, s, "C1")
	id := recording()
	caps := iptvCaps("m3u", "C1")
	caps.HLSContainers = []string{"mpegts"}
	info, err := s.Tune(t.Context(), owner, strictChannel(t, s, "C1"), caps)
	if err != nil {
		t.Fatal(err)
	}
	tv := &slowTelevision{ResponseRecorder: httptest.NewRecorder(), began: make(chan struct{}), goOn: make(chan struct{})}
	watching, leave := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.ServeContinuous(tv, httptest.NewRequestWithContext(watching, http.MethodGet, "/stream.ts", nil), info.ID, owner)
	}()
	<-tv.began
	for range 5 {
		size := written()
		waitFor(t, "the recording goes on", func() bool { return written() > size })
		sleepCtx(t.Context(), 2*time.Second)
	}
	if got := recording(); got != id {
		t.Error("the recording was interrupted")
	}
	if asked, ended := p.count("/1.ts"); asked != 1 || ended != 0 {
		t.Errorf("the provider was asked %d times, %d streams ended", asked, ended)
	}
	close(tv.goOn)
	leave()
	<-done
}
