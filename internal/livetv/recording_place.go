package livetv

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/livetv/dvr"
	"github.com/braedonsaunders/ether/internal/transcode"
)

// A recording that runs keeps its line at the provider, its converting place and its share
// of its viewer's streams until it ends, is stopped or its window is over. That goes for the
// time in which its own stream has ended, too: nobody's press takes them in between.

// recorderOf is the recording a tune is made for; nil for a viewer's.
func recorderOf(ctx context.Context) *dvrRecorder {
	r, _ := ctx.Value(dvrTuneKey{}).(*dvrRecorder)
	return r
}

// keepLine counts a line of account for a recording while it has none open.
func (r *tapRegistry) keepLine(account, job string) {
	if account == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.kept == nil {
		r.kept = map[string]map[string]bool{}
	}
	if r.kept[account] == nil {
		r.kept[account] = map[string]bool{}
	}
	r.kept[account][job] = true
}

func (r *tapRegistry) dropLine(job string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for account, jobs := range r.kept {
		if delete(jobs, job); len(jobs) == 0 {
			delete(r.kept, account)
		}
	}
}

// interruptedLocked keeps the places of a recording whose session ends before it. Caller
// holds ss.mu.
func (r *dvrRecorder) interruptedLocked(ss *session) {
	if r == nil || !r.running.Load() || r.windowOver() {
		return
	}
	account := ss.providerAccountLocked()
	r.d.s.inputRelay.taps.keepLine(account, r.job.ID)
	r.asks(account)
	r.keepLogin(account, ss.info.Channel.ID)
	if work := ss.encoderWorkLocked(); work != nil {
		r.work.Store(work)
		r.holdEncoder(transcode.WithHeldPlace(context.Background(), func() bool { return true })) // ss has it still
	}
}

// keepLogin keeps the sign-in of a pool that the recording had, also from other servers.
func (r *dvrRecorder) keepLogin(account, channel string) {
	p := &r.d.s.loginPool
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, l := range p.live {
		if l.source != account || l.lost.Load() || r.login.Load() != nil {
			continue
		}
		for g := range l.grants {
			if g.histChannel == channel {
				l.refs++
				r.login.Store(l)
				return
			}
		}
	}
}

// dropLogin gives it back, except for an input of its own that goes on with it.
func (r *dvrRecorder) dropLogin(exceptKey string) {
	if r == nil {
		return
	}
	if l := r.login.Load(); l != nil && l.key != exceptKey && r.login.CompareAndSwap(l, nil) {
		r.d.s.releaseLogin(l)
	}
}

// windowOver reports that a recording only waits for its last piece. Whoever needs its line
// takes it then.
func (r *dvrRecorder) windowOver() bool {
	end := r.captureUntil.Load()
	return end != 0 && end <= r.d.s.o.Now().UnixNano()
}

// records reports a recording of this channel that runs. While its input is silent, the
// second one that is opened beside it is no spare: without it there would be a gap.
func (d *dvrRuntime) records(channel string) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, r := range d.active {
		if r.running.Load() && !r.windowOver() && r.job.Programme.ChannelID == channel {
			return true
		}
	}
	return false
}

// encoderWorkLocked is what a session converts; nil if it doesn't. Caller holds ss.mu.
func (ss *session) encoderWorkLocked() *transcode.ChannelWork {
	info := ss.info.MediaInfo
	converts := ss.broadcast != nil || ss.owned != nil && ss.owned.relay != nil && !ss.owned.relay.copying()
	if !converts {
		return nil
	}
	work := &transcode.ChannelWork{Codec: "h264", Height: 1080, FPSNum: 30, FPSDen: 1}
	if info != nil && info.Video() != nil && info.Video().Height > 0 {
		work.Height = min(info.Video().Height, 1080)
	}
	work.WorkingHeight = work.Height
	return work
}

// holdEncoder takes back the converting place of a recording that has just ended its
// session; giveEncoder leaves it to the recording's own next start.
func (r *dvrRecorder) holdEncoder(ctx context.Context) {
	work := r.work.Load()
	source, ok := r.d.s.transcoder().(interface {
		ReserveChannelEncoder(context.Context, transcode.ChannelWork, string) (*transcode.ChannelGrant, error)
	})
	if work == nil || !ok || r.encoder.Load() != nil || !r.running.Load() || r.windowOver() {
		return
	}
	if grant, err := source.ReserveChannelEncoder(ctx, *work, ""); err == nil {
		if old := r.encoder.Swap(grant); old != nil {
			old.Release()
		}
	}
}

// withEncoder lets a start of the recording follow on the place that it holds.
func (r *dvrRecorder) withEncoder(ctx context.Context) context.Context {
	if r == nil || r.encoder.Load() == nil {
		return ctx
	}
	return transcode.WithHeldPlace(ctx, func() bool { return r.encoder.Load() != nil })
}

func (r *dvrRecorder) giveEncoder() {
	if r == nil {
		return
	}
	if grant := r.encoder.Swap(nil); grant != nil {
		grant.Release()
	}
}

// asks says that a recording which already ran is about to ask these accounts for its line
// again: a press on one of them lets it go first, once.
func (r *dvrRecorder) asks(accounts ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.accounts = accounts
	if r.asking == nil {
		r.asking = make(chan struct{})
	}
}

func (r *dvrRecorder) asked() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.asking != nil {
		close(r.asking)
		r.asking = nil
	}
}

// resumes tells that a job was already recording when Ether or its node ended.
func (r *dvrRecorder) resumes(ctx context.Context) {
	if r.job.RecordingID == "" || r.job.Status != dvr.JobRecording && r.job.Reason != waitingForTuner {
		return
	}
	r.running.Store(true)
	if c, err := r.d.s.Channel(ctx, r.job.Programme.ChannelID); err == nil {
		r.asks(channelAccounts(c)...)
	}
}

func channelAccounts(c Channel) (accounts []string) {
	for _, src := range c.StreamSources {
		if account := providerSourceID(c, src); account != "" && !slices.Contains(accounts, account) {
			accounts = append(accounts, account)
		}
	}
	if len(accounts) == 0 && c.SourceID != "" {
		accounts = append(accounts, c.SourceID)
	}
	return accounts
}

// askWaitRecording bounds how long a press waits for that.
const askWaitRecording = 5 * time.Second

// letRecordingAsk holds a viewer's start while a recording that already ran asks this
// account for its line again.
func (d *dvrRuntime) letRecordingAsk(ctx context.Context, account string) {
	if d == nil || account == "" || recorderOf(ctx) != nil {
		return
	}
	var waits []chan struct{}
	d.mu.Lock()
	for _, r := range d.active {
		r.mu.Lock()
		if r.asking != nil && slices.Contains(r.accounts, account) {
			waits = append(waits, r.asking)
		}
		r.mu.Unlock()
	}
	d.mu.Unlock()
	if len(waits) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, askWaitRecording)
	defer cancel()
	for _, asking := range waits {
		select {
		case <-asking:
		case <-ctx.Done():
			return
		}
	}
}

// recordingHolds words a refusal whose reason is a recording that runs: it has a line of an
// account this channel plays from, a converting place, or a share of this viewer's streams.
func (s *Service) recordingHolds(c Channel, userID int64, err error) error {
	d := s.recorder
	busy, encoder := errors.Is(err, ErrProviderBusy), errors.Is(err, transcode.ErrTooManyTranscodes)
	if d == nil || err == nil || !busy && !encoder && !errors.Is(err, core.ErrStreamLimit) ||
		errors.As(err, new(*core.RecordingHoldsError)) || errors.As(err, new(*core.ServerStreamLimitError)) {
		return err
	}
	accounts := channelAccounts(c)
	var running []*dvrRecorder
	d.mu.Lock()
	for _, r := range d.active {
		if r.running.Load() {
			running = append(running, r)
		}
	}
	d.mu.Unlock()
	for _, r := range running {
		holds, place := false, core.RecordingStream
		switch id := r.session.Load(); {
		case busy:
			place = core.RecordingLine
			holds = s.inputRelay.taps.keepsLine(accounts, r.job.ID) || s.inputRelay.taps.keepsSpare(accounts)
			if id != nil {
				holds = holds || s.sessionHas(*id, func(ss *session) bool { return slices.ContainsFunc(accounts, ss.holdsAccountLocked) })
			}
		case encoder:
			place = core.RecordingEncoder
			holds = r.encoder.Load() != nil || id != nil && s.sessionHas(*id, func(ss *session) bool { return ss.encoderWorkLocked() != nil })
		default:
			holds = r.userID == userID
		}
		if holds {
			return &core.RecordingHoldsError{Holds: place, Cause: err}
		}
	}
	return err
}

func (r *tapRegistry) keepsLine(accounts []string, job string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.ContainsFunc(accounts, func(account string) bool { return r.kept[account][job] })
}

func (s *Service) sessionHas(id string, has func(*session) bool) bool {
	s.mu.Lock()
	ss := s.sessions[id]
	s.mu.Unlock()
	if ss == nil {
		return false
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return has(ss)
}

// endPlaces gives everything back that the recording kept.
func (r *dvrRecorder) endPlaces() {
	r.running.Store(false)
	r.asked()
	r.giveEncoder()
	r.dropLogin("")
	r.d.s.inputRelay.taps.dropLine(r.job.ID)
	if limiter, ok := r.d.s.o.Playback.(channelLimiter); ok {
		if p := r.place.Load(); p != nil {
			p.giveBack(r, limiter)
		}
	}
	if p := r.place.Load(); p != nil { // the next recording of its viewer may share it
		r.d.s.mu.Lock()
		if p.rec == r {
			p.rec = nil
		}
		r.d.s.mu.Unlock()
	}
}
