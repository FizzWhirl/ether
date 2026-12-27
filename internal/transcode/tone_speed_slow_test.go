package transcode

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/store"
)

// A server converts 4K HDR so slowly that the measurement runs out of its time. Nobody
// plays. It is not measured again every two minutes, and never may a measurement take
// the card from the films.
func TestASlowToneMeasurementLeavesTheServerAlone(t *testing.T) {
	type server struct {
		*Manager
		cache   *vaapiSpeedCache
		decode  *decodeProbeCache
		samples held[int]
	}
	run := func(name string, test func(t *testing.T, s *server)) {
		t.Run(name, func(t *testing.T) {
			db, dir := store.OpenTest(t), t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				s := &server{Manager: &Manager{tempDir: dir, log: slog.New(slog.DiscardHandler)}}
				s.opts.hardwareCachePath, s.opts.decodeDB = "managed", db
				s.opts.channelCheckReady = func() bool { return true }
				s.opts.cpuLoad = func() float64 { return 0 }
				s.runner = hardwareRunner{gate: &hardwareCapacity{}, log: s.log, Runner: sourceProbeTestRunner{run: func(ctx context.Context, cmd Command) error {
					if argValue(cmd.Args, "-c:v") == "libx265" {
						s.samples.set(s.samples.get() + 1)
						return nil
					}
					<-ctx.Done()
					return ctx.Err()
				}}}
				st := &hardwareState{hw: core.HWAccel{Name: AccelVAAPI, Encoders: []string{"h264_vaapi"}},
					feat: features{filters: map[string]bool{"tonemapx": true, "scale_vaapi": true}, encoders: map[string]bool{"h264_vaapi": true}}}
				s.decode = newDecodeProbeCache(nil, "", "", dir, nil)
				defer s.decode.close()
				s.decode.db = db
				s.decode.restoreHardwareCache(cachedHardwareDevice{DecodeBuild: "ffmpeg-build", DecodeIdentity: "gpu-driver"})
				st.feat.decode = s.decode
				st.feat.vaapiToneMap = func(vaapiToneKey) vaapiToneMethod { return vaapiToneOpenCL }
				s.cache = newVAAPISpeedCacheFor(s.Manager, st)
				st.vaapiSpeed = s.cache
				defer s.cache.close()
				s.state.Store(st)
				test(t, s)
			})
		})
	}
	// pass is what the server does once a second.
	pass := func(t *testing.T, s *server, d time.Duration) {
		t.Helper()
		for range d / time.Second {
			st := s.currentHardware()
			if hasObservedHardwareFormats(st) && s.hardwareChecksIdle() {
				s.probeObservedFormats(st)
			}
			time.Sleep(time.Second)
			synctest.Wait()
			if s.hardwareGateLocked().coolingDown(st.hw) {
				t.Fatalf("measurement %d takes the card from the films", s.samples.get())
			}
		}
	}

	run("the size after a stored one", func(t *testing.T, s *server) {
		key := vaapiSpeedKey{vaapiToneKey: vaapiToneKey{source: rangeHDR10, encoder: "h264_vaapi"}, input: 2160, output: 1080}
		s.cache.saveMeasurement(key, vaapiSpeedResult{cpu: 1.6, cpuScale: true})
		s.cache.loadStored(t.Context(), s.decode)
		s.cache.demand(key) // as every start does with what is stored
		pass(t, s, time.Hour)
		if n := s.samples.get(); n != 1 {
			t.Errorf("measured %d times while nobody plays, want once", n)
		}
		key.output = 2160
		if result, ok := s.cache.measured(key); ok || result.cpu != 0 || result.gpu != 0 {
			t.Errorf("a speed was made out of it: %+v, known %v", result, ok)
		}
		s.cache.demand(key) // somebody plays such a film
		pass(t, s, time.Hour)
		if n := s.samples.get(); n != 2 {
			t.Errorf("measured %d times after a film asked once, want twice", n)
		}
	})
	run("the one for Live TV", func(t *testing.T, s *server) {
		tv, off := context.WithCancel(t.Context())
		defer off()
		go s.cache.prepareLiveSDRForIdentity(tv, liveSDRStoreIdentity{build: "ffmpeg", key: "gpu"})
		pass(t, s, time.Hour)
		if n := s.samples.get(); n != 1 {
			t.Errorf("measured %d times while nobody watches, want once", n)
		}
	})
	run("the usual one", func(t *testing.T, s *server) {
		s.cache.wantUsual()
		pass(t, s, time.Hour)
		if n := s.samples.get(); n < 2 {
			t.Errorf("measured %d times; it is tried again with growing rests", n)
		}
	})
}
