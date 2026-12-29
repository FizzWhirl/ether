package livetv

import (
	"strings"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/transcode"
)

// Only a picture that came torn from the provider counts, only while somebody watches, and
// a start that stays sound for five minutes forgets the torn one before it.
func TestWhichStartsCountAsTorn(t *testing.T) {
	bin := brokenIfBad(t)
	for _, tc := range []struct {
		name   string
		start  string // pieces of 30 s: - whole, + packets of the picture missing, r and l broken behind a reconnect or a skip of our reader, b broken without
		before int    // torn starts remembered
		after  int
	}{
		{"torn", "- + + +", 0, 1},
		{"the second in a row", "- + + +", 1, 2},
		{"broken pictures, all packets there", "- b b b", 0, 1},
		{"broken behind reconnects", "- r r r", 0, 0},
		{"broken where our reader skipped", "- l l l", 0, 0},
		{"torn between reconnects", "- r + +", 0, 0},
		{"a whole piece in between", "- r - + + +", 0, 1},
		{"nobody saw it", "+ + + +", 0, 0},
		{"whole for less than five minutes", "- - - - - - - - -", 1, 1},
		{"whole for five minutes", "- - - - - - - - - -", 1, 0},
		{"torn once within them", "- - - - - + - - - - -", 1, 1},
		{"torn later", "- - - - - - - - - - + + +", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testService(t, Options{Transcoder: &decoderAt{path: bin}})
			src := StreamSource{ID: "src"}
			ss := &session{ctx: t.Context(), info: SessionInfo{ID: "torn", Channel: Channel{ID: "c"}}, inputSource: src}
			g := &inputGrant{ctx: t.Context(), cancel: func() {}}
			s.inputRelay.health.Store(ss, g)
			for range tc.before {
				s.history.update("c", src, func(h *SourceHistory) { h.Unsound.Torn = append(h.Unsound.Torn, s.o.Now()) })
			}
			info := core.MediaInfo{Container: "mpegts", Streams: []core.StreamInfo{{Type: "video", Codec: "h264", Width: 1280, Height: 720}}}
			p := s.newRelayProducer(ss, info, core.ClientCaps{}, core.Decision{Container: transcode.ContainerMPEGTS, VideoCopy: true}, 2*time.Second)
			p.openedMedia = true
			h := UpstreamHealth{Kind: "ts"}
			for _, piece := range strings.Fields(tc.start) {
				switch piece {
				case "+":
					h.torn += 6
				case "r":
					h.Reconnects++
				case "l":
					h.lapped++
				}
				g.snap.Store(&healthSnap{h: h})
				data := "good"
				if strings.ContainsAny(piece, "rlb") {
					data = "bad"
				}
				p.accept(&ownedSegment{ext: "ts", dur: 30 * time.Second, data: []byte(data), format: mediaFormat{known: true, video: "h264", width: 1280, height: 720}})
				if piece == "-" {
					p.tl.mu.Lock()
					p.tl.window = []*ownedSegment{{dur: 30 * time.Second}}
					p.tl.mu.Unlock()
				}
			}
			if got, _ := s.sourceHistory("c", src); len(got.Unsound.Torn) != tc.after {
				t.Errorf("%d torn starts are remembered, want %d", len(got.Unsound.Torn), tc.after)
			}
		})
	}
}

// Two torn starts convert the next one, both within a day by the clock.
func TestTwoTornStartsConvertTheNext(t *testing.T) {
	now := time.Now()
	ago := func(ages ...time.Duration) (h SourceHistory) {
		for _, age := range ages {
			h.Unsound.Torn = append(h.Unsound.Torn, now.Add(-age))
		}
		return h
	}
	for _, tc := range []struct {
		name string
		h    SourceHistory
		want bool
	}{
		{"what earlier versions stored", SourceHistory{DamageEvents: 5000, MediaSeconds: 60, LastMode: "copy", LastOutcome: "escalated"}, false},
		{"one", ago(time.Hour), false},
		{"two", ago(2*time.Hour, time.Hour), true},
		{"the first a day ago", ago(24*time.Hour, time.Hour), false},
		{"the clock was put back", ago(-time.Hour, -2*time.Hour), false},
	} {
		if got := tc.h.Unsound.torn(now); got != tc.want {
			t.Errorf("%s: converted %t", tc.name, got)
		}
	}
}
