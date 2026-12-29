package usenet

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/usenet/nntptest"
)

// awayLine is a line to a news server that goes away: what is open breaks, and a new
// connection is answered by answer, or by nobody when that is empty.
type awayLine struct {
	srv    *nntptest.Server
	until  atomic.Int64
	answer string
	dials  atomic.Int32
}

func (l *awayLine) away() bool { return time.Now().UnixNano() < l.until.Load() }

func (l *awayLine) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if !l.away() {
		c, err := l.srv.Dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &awayConn{Conn: c, line: l}, nil
	}
	l.dials.Add(1)
	near, far := net.Pipe()
	if l.answer == "busy" {
		go fullAtLogin(far)
	} else if l.answer != "" {
		go func() {
			_, _ = far.Write([]byte(l.answer + "\r\n"))
			_ = far.Close()
		}()
	}
	return near, nil
}

type awayConn struct {
	net.Conn
	line *awayLine
}

func (c *awayConn) Read(p []byte) (int, error) {
	if c.line.away() {
		return 0, syscall.ECONNRESET
	}
	return c.Conn.Read(p)
}

// Two news providers with open connections are away: their servers are full, or say
// nothing to a new connection. Somebody asks three seconds into it. What is asked ends
// soon with the providers unavailable, so that another source can play, and nobody asks a
// full server for ever. When they are back, so are the articles.
func TestProvidersWithoutAPlaceAreAway(t *testing.T) {
	for name, answer := range map[string]string{"full": "502 too many connections", "silent": ""} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var lines []*awayLine
				var providers []config.UsenetProvider
				ids := make([]string, 40)
				for i := range ids {
					ids[i] = fmt.Sprintf("%d@x", i)
				}
				for _, p := range []string{"one", "two"} {
					srv := nntptest.Start(t, nntptest.Options{Pipe: true, Latency: 20 * time.Millisecond})
					for _, id := range ids {
						addSeg(t, srv, id, []byte("data"))
					}
					l := &awayLine{srv: srv, answer: answer}
					c := srv.Provider(p, 10)
					c.Host = p + ".test"
					lines, providers = append(lines, l), append(providers, c)
				}
				f := New(providers, Options{MinIdle: 2, KeepAlive: -1, DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					if host, _, _ := net.SplitHostPort(addr); host == "one.test" {
						return lines[0].dial(ctx, network, addr)
					}
					return lines[1].dial(ctx, network, addr)
				}})
				defer f.Close()
				read := func(ctx context.Context) error {
					for _, id := range ids {
						if _, err := f.Body(ctx, id, nil, core.PriorityLive); err != nil {
							return err
						}
					}
					return nil
				}
				if err := read(t.Context()); err != nil {
					t.Fatal(err)
				}
				out := time.Now()
				for _, l := range lines {
					l.until.Store(out.Add(35 * time.Second).UnixNano())
				}
				playing, stop := context.WithCancel(t.Context())
				defer stop()
				go func() { // the title that plays goes on wanting articles
					for playing.Err() == nil {
						_ = read(playing)
						time.Sleep(200 * time.Millisecond)
					}
				}()
				time.Sleep(3 * time.Second)
				pressed := time.Now()
				_, err := f.StatMany(t.Context(), ids)
				if took := time.Since(pressed); !errors.Is(err, core.ErrSourceUnavailable) || took > 3500*time.Millisecond {
					t.Errorf("asked after %v: %v", took, err)
				}
				if f.HasServingProvider() {
					t.Error("a provider without a place counts as serving")
				}
				time.Sleep(time.Until(out.Add(34 * time.Second)))
				for i, l := range lines {
					t.Logf("provider %d: %d new connections in 34 s", i, l.dials.Load())
					if l.dials.Load() > 2*10 {
						t.Errorf("more than two full pools of attempts while away")
					}
				}
				stop()
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				for {
					err := read(ctx)
					if err == nil {
						break
					}
					if ctx.Err() != nil {
						t.Fatal("never back:", err)
					}
					time.Sleep(200 * time.Millisecond)
				}
				t.Logf("back %v after the outage", time.Since(out)-35*time.Second)
			})
		})
	}
}
