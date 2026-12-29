package livetv

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/operatorpolicy"
)

// Every start of a channel copies the picture, and what goes wrong while it runs is dealt
// with there. A provider that tears the picture all the time, or stops sending again and
// again, would show that at every start. So its source remembers it: twice within a day, and
// the next start is converted from the beginning. The shared encoder conceals what is torn
// and has a picture for the time in which nothing comes. One play without it clears it.

const (
	// unsoundFor is how long, by the clock, a torn start or a silence counts.
	unsoundFor = 24 * time.Hour
	// soundCopy is how much copied picture without one torn piece clears the torn starts.
	// A channel that is torn all the time shows it within three pieces, half a minute with
	// the longest that are copied. This is ten times as long.
	soundCopy = 5 * time.Minute
	// silenceSeen is how long a viewer has had nothing new to see, after all that had been
	// sent was through, when the provider's silence counts. Shorter ones pass in what a
	// player holds itself.
	silenceSeen = 2 * time.Second
	// silenceOpening is the start of a play in which none counts: a provider that sends in
	// bursts can be joined in the middle of one, and then sends less than its pause is long.
	// Two silences less than this apart are one.
	silenceOpening = 15 * time.Second
	// unbrokenPlay is a play without a silence that clears them. A provider that falls silent
	// does it every few minutes; this is three times churnWindow.
	unbrokenPlay = 3 * churnWindow
)

// unsoundSource is when a source tore the picture or stopped sending, the last two of each,
// the older first. Several servers share it like the rest of the history.
type unsoundSource struct {
	Torn   []time.Time `json:"torn,omitempty"`
	Silent []time.Time `json:"silent,omitempty"`
}

func (u unsoundSource) torn(now time.Time) bool   { return twiceWithin(u.Torn, now) }
func (u unsoundSource) silent(now time.Time) bool { return twiceWithin(u.Silent, now) }

func twiceWithin(times []time.Time, now time.Time) bool {
	return len(times) == 2 && !slices.ContainsFunc(times, func(at time.Time) bool {
		age := now.Sub(at)
		return age < 0 || age >= unsoundFor
	})
}

// noteUnsound is the only writer of a source's unsoundSource: another time in one of its
// lists, or none any more.
func (s *Service) noteUnsound(channelID string, src StreamSource, list func(*unsoundSource) *[]time.Time, happened bool) {
	if src.ID == "" || strings.HasPrefix(channelID, directChannelPrefix) {
		return
	}
	if h, _ := s.sourceHistory(channelID, src); !happened && len(*list(&h.Unsound)) == 0 {
		return
	}
	now := s.o.Now()
	s.history.update(channelID, src, func(h *SourceHistory) {
		times := list(&h.Unsound)
		if !happened {
			*times = nil
			return
		}
		next := append(slices.Clone(*times), now)
		*times = next[max(0, len(next)-2):]
	})
}

func tornTimes(u *unsoundSource) *[]time.Time   { return &u.Torn }
func silentTimes(u *unsoundSource) *[]time.Time { return &u.Silent }

// inputMark is what of Ether's own, or of the connection, can tear a picture that the
// provider sent whole.
type inputMark struct {
	producer, reconnects int
	stalls, lapped       int64
}

// tornStart is what a start has shown of the source it copies (run loop only).
type tornStart struct {
	source string
	torn   bool          // it counted as a torn one
	sound  time.Duration // copied without a torn piece since the last
	whole  inputMark     // at the last whole piece
	ours   bool          // a torn piece since then can come from Ether or the connection
}

// piece judges a copied piece. lost says that packets of the picture were missing in what
// the provider sent.
func (t *tornStart) piece(source string, length time.Duration, damaged, lost bool, now inputMark) {
	if t.source != source {
		*t = tornStart{source: source, whole: now}
	}
	if !damaged {
		t.whole, t.ours = now, false
		t.sound += length
		return
	}
	t.sound = 0
	t.ours = t.ours || !lost && now != t.whole
}

// noteTornStart remembers that the picture of this source had to be converted while
// somebody watched.
func (p *relayProducer) noteTornStart(channelID string, src StreamSource) {
	if p.opening.torn || p.opening.ours || !p.tl.started() {
		return
	}
	p.opening.torn = true
	p.s.noteUnsound(channelID, src, tornTimes, true)
}

// noteSoundStart forgets the torn starts of a source that stayed whole in this one.
func (p *relayProducer) noteSoundStart(channelID string, src StreamSource) {
	if !p.opening.torn && p.opening.sound >= soundCopy {
		p.s.noteUnsound(channelID, src, tornTimes, false)
	}
}

// silenceWatch counts how often a play had nothing new to show because its provider sent
// nothing.
type silenceWatch struct {
	source string
	opened time.Time
	since  time.Time // without a silence
	began  time.Time // the silence that was just seen
	last   time.Time // when the one before was last seen
	marked int       // how many of this play the source remembers
}

// seen reports a silence that a viewer notices, for as long as it lasts. dry is the time
// since all that had been sent was shown.
func (w *silenceWatch) seen(source string, dry time.Duration, h UpstreamHealth, now time.Time) bool {
	if w.source != source || w.opened.IsZero() {
		*w = silenceWatch{source: source, since: now, opened: now}
	}
	if dry < silenceSeen || h.DataAge < silenceSeen {
		return false
	}
	w.began, w.since = now.Add(-dry), now
	return now.Sub(w.opened) >= silenceOpening
}

// count takes the silence that was seen into the play and the source's history, once. A few
// pictures in between don't make it two. It reports the second one within churnWindow, which
// also counts for the next start: a play with two of them has shown as much as two plays
// with one.
func (w *silenceWatch) count(s *Service, channelID string, src StreamSource, now time.Time) (again bool) {
	before := w.last
	w.last = now
	if !before.IsZero() && w.began.Sub(before) < silenceOpening {
		return false
	}
	again = !before.IsZero() && w.began.Sub(before) < churnWindow
	if w.marked == 0 || again && w.marked == 1 {
		w.marked++
		s.noteUnsound(channelID, src, silentTimes, true)
	}
	return again
}

// clear forgets the silences of a source that sent without one for unbrokenPlay.
func (w *silenceWatch) clear(s *Service, channelID string, src StreamSource, now time.Time) {
	if !w.since.IsZero() && now.Sub(w.since) >= unbrokenPlay {
		w.since = now
		s.noteUnsound(channelID, src, silentTimes, false)
	}
}

// startsUnsound reports why a channel starts on the shared encoder instead of as a copy, or
// "". Its first source decides. Where that encoder is refused, the copy plays.
func (s *Service) startsUnsound(c Channel) string {
	candidates := s.orderedSourceCandidates(c)
	if len(candidates) == 0 {
		return ""
	}
	h, ok := s.sourceHistory(c.ID, candidates[0])
	if !ok {
		return ""
	}
	now, why := s.o.Now(), ""
	switch {
	case h.Unsound.silent(now):
		why = "the provider fell silent twice"
	case h.Unsound.torn(now):
		why = "its last two starts were torn"
	default:
		return ""
	}
	if facts := h.TuneFacts; facts != nil && now.Sub(facts.At) < tuneFactsLifetime {
		if code, _ := steadyRefusal(&facts.Info); code == steadyRefusedUHD || code == steadyRefusedHDR {
			// The shared encoder would refuse it after opening the source once more.
			return ""
		}
	}
	return why
}

// convertsTorn reports that a start which the shared encoder can't take (4K, HDR) is
// converted from the beginning for its viewer alone.
func (s *Service) convertsTorn(ss *session, info core.MediaInfo) bool {
	ss.mu.Lock()
	c, src, refused, copyFirst := ss.info.Channel, ss.inputSource, ss.steadyRefused, ss.copyFirst
	ss.mu.Unlock()
	if copyFirst || refused != steadyRefusedCopy && refusedForNow(refused) ||
		!s.o.OperatorPolicy.Allows(operatorpolicy.VideoEncode) || !s.convertsInTime(info) {
		return false
	}
	h, ok := s.sourceHistory(c.ID, src)
	return ok && h.Unsound.torn(s.o.Now())
}

// watchSilences judges the source of a converted play that remembers silences, so that they
// don't outlive them. The viewer sees none here, and what is counted is what a copy would
// have shown: the programme sent so far is through and nothing comes.
func (p *providerBroadcastPlanner) watchSilences(ctx context.Context) {
	var watch silenceWatch
	var until time.Time
	edge := int64(-1)
	for sleepCtx(ctx, 500*time.Millisecond) {
		p.mu.Lock()
		link := p.link
		p.mu.Unlock()
		if link == nil {
			continue
		}
		if h, _ := p.s.sourceHistory(p.channel.ID, link.src); len(h.Unsound.Silent) == 0 {
			continue
		}
		h, ok := p.s.inputHealth(link.ss)
		if !ok || h.EdgePTS < 0 {
			continue // no transport stream: nothing tells what has been sent
		}
		now := time.Now()
		source := link.src.ID + "\x00" + link.src.URL
		if watch.source != source || edge < 0 {
			until, edge = now, h.EdgePTS
		}
		sent := time.Duration(h.EdgePTS-edge) * time.Second / tsClockHz
		if sent < 0 || sent > time.Minute {
			sent = 0 // another clock
			until = later(until, now)
		}
		if h.EdgePTS != edge {
			until, edge = later(until, now).Add(sent), h.EdgePTS
		}
		if watch.seen(source, now.Sub(until), h, now) {
			watch.count(p.s, p.channel.ID, link.src, now)
		}
		watch.clear(p.s, p.channel.ID, link.src, now)
	}
}
