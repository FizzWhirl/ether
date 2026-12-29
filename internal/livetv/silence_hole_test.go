package livetv

import (
	"testing"
	"time"
)

// A provider that comes back after a silence without what it left out has a clock that jumped.
// The stream goes on where it ended, sound and picture together. One that only was late, or
// sends in bursts, keeps its clock, and so does a jump without a silence.
func TestASilenceLeavesNoHoleInTheClock(t *testing.T) {
	for _, tc := range []struct {
		name         string
		silent, lost time.Duration
		want         time.Duration // the largest step of the picture's clock
		again        bool
	}{
		{name: "7 s, nothing of it is sent later", silent: 7 * time.Second, lost: 7 * time.Second, want: 200 * time.Millisecond},
		{name: "twice", silent: 7 * time.Second, lost: 7 * time.Second, want: 200 * time.Millisecond, again: true},
		{name: "30 s", silent: 30 * time.Second, lost: 30 * time.Second, want: 200 * time.Millisecond},
		{name: "a burst after 6 s", silent: 6 * time.Second, want: 40 * time.Millisecond},
		{name: "a jump without a silence", silent: 40 * time.Millisecond, lost: 7 * time.Second, want: 7*time.Second + 40*time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := &tsGen{cc: map[int]byte{}, dts: 90000, gop: 25}
			c := newClockedFeed()
			play := func(first time.Duration) {
				for i := range 50 {
					after := 40 * time.Millisecond
					if i == 0 {
						after = first
					}
					c.feed(g.next(), after)
				}
			}
			play(0)
			resume := func() { g.dts += int64(tc.lost/time.Millisecond) * 90; play(tc.silent) }
			resume()
			if tc.again {
				resume()
			}
			var last, step [2]int64
			for b := c.out; len(b) >= tsPacket; b = b[tsPacket:] {
				which := map[int]int{0x100: 0, 0x101: 1}
				i, ok := which[pid(b)]
				if !ok || b[1]&0x40 == 0 {
					continue
				}
				pts, dts := pesTimes(b, payloadAt(b))
				if dts < 0 {
					dts = pts
				}
				v := readTS(b[dts:])
				if last[i] > 0 {
					if v <= last[i] {
						t.Fatalf("PID %d goes back by %d", 0x100+i, last[i]-v)
					}
					step[i] = max(step[i], v-last[i])
				}
				last[i] = v
			}
			for i, s := range step {
				if got := time.Duration(s) * time.Second / tsClockHz; got > tc.want+100*time.Millisecond || tc.lost > 0 && tc.silent < time.Second && got < tc.lost {
					t.Errorf("PID %d jumps by %v, want at most %v", 0x100+i, got, tc.want)
				}
			}
			if apart := time.Duration(last[0]-last[1]) * time.Second / tsClockHz; apart.Abs() > 200*time.Millisecond {
				t.Errorf("sound and picture are %v apart", apart)
			}
		})
	}
}
