package sessions

import (
	"context"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/store"
	"net/http/httptest"
	"testing"
	"time"
)

// A lease tells what an Xtream login plays. It refuses nothing, also past the login's own
// limit, and goes with its playback, but not while another playback of the same has it.
func TestAnXtreamLeaseOnlyCounts(t *testing.T) {
	db := store.OpenTest(t)
	ctx := context.Background()
	now := time.Now()
	if _, err := db.ExecContext(ctx, `INSERT INTO auth_users(id,username,title,active,created_at,updated_at,stream_limit) VALUES(1,'viewer','Viewer',1,0,0,3)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO identity_grants(hash,viewer_id,surface,device_id,client,product,version,created,last_used,expires,xtream_stream_limit) VALUES('grant',1,'xtream','tv','','','',0,0,?,2)`, now.Add(time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	b := &Broker{deps: BrokerDeps{DB: db, SurfacePolicy: testSessionPolicy, Now: func() time.Time { return now }}, sessions: map[string]*brokerSession{}}
	s := &lazyStreams{db: db, broker: b, protocol: "xtream", grants: xtreamGrants{}}
	r := httptest.NewRequest("GET", "http://ether.test/file", nil)
	r.RemoteAddr = "192.0.2.1:1234"
	plays := func(item string) xtreamLeaseKey {
		t.Helper()
		_, release, err := s.acquireXtreamConnection(r, "grant", 1, "", item, "tv-"+item)
		if err != nil {
			t.Fatalf("%s: %v", item, err)
		}
		release()
		_, target, _ := xtreamBinding(r, "", item)
		return xtreamLeaseKey{"grant", target}
	}
	active := func(what string, want int) {
		t.Helper()
		if n, err := s.AppConnections(ctx, "password"); err != nil || n != want {
			t.Fatalf("%s: %d active, %v, want %d", what, n, err, want)
		}
	}
	for _, item := range []string{"movie/1", "movie/2", "movie/3"} {
		plays(item)
	}
	active("three at a limit of two", 3)
	if limit, err := s.AppConnectionLimit(ctx, "password"); err != nil || limit != 2 {
		t.Fatal("effective limit", limit, err)
	}

	written := now.UnixMilli()
	old, again := &brokerSession{xtreamLease: plays("movie/1"), xtreamWritten: written}, &brokerSession{xtreamLease: plays("movie/1"), xtreamWritten: written}
	old.public.ViewerID, again.public.ViewerID = 1, 1
	b.sessions["again"] = again
	b.mu.Lock()
	b.dropXtreamLeaseLocked(old)
	b.mu.Unlock()
	active("one of two playbacks of the same is over", 3)
	delete(b.sessions, "again")
	b.mu.Lock()
	b.dropXtreamLeaseLocked(again)
	b.mu.Unlock()
	for deadline := time.Now().Add(mustCome); ; time.Sleep(10 * time.Millisecond) {
		if n, _ := s.AppConnections(ctx, "password"); n == 2 {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("the lease stayed after its playback: %d", n)
		}
	}
	// Another server plays the same film again before the end of the old playback is noted.
	late := xtreamLeaseWrite{xtreamLeaseKey: plays("movie/2"), viewer: 1, created: written, drop: true}
	now = now.Add(time.Second)
	plays("movie/2")
	if err := b.writeXtreamLease(ctx, db, late); err != nil {
		t.Fatal(err)
	}
	active("a late end", 2)
	now = now.Add(xtreamConnectionTTL + time.Second)
	active("nobody asked any more", 0)
	if _, err := db.ExecContext(ctx, `UPDATE identity_grants SET revoked=1`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.acquireXtreamConnection(r, "grant", 1, "", "movie/2", "tv-movie/2"); err == nil {
		t.Fatal("a login that was taken back still plays")
	}
}

type xtreamGrants struct{}

func (xtreamGrants) GrantReference(context.Context, string, string) (string, *core.Viewer, error) {
	return "grant", &core.Viewer{ID: 1}, nil
}
func (xtreamGrants) ValidateGrantReference(context.Context, string, string, int64) error { return nil }

// One viewer's sign-in waits for the database. The stream of another one is noted meanwhile.
func TestASlowDatabaseHoldsUpNoOtherLease(t *testing.T) {
	db := store.OpenTest(t)
	db.SetMaxOpenConns(1)
	taken, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	apply := make(chan struct{})
	writes := store.NewOutbox(store.OutboxOptions[xtreamLeaseKey, xtreamLeaseWrite]{Name: "leases", Cap: 8,
		Apply: func(context.Context, xtreamLeaseKey, xtreamLeaseWrite) error { <-apply; return nil }})
	defer writes.Close(context.Background())
	defer close(apply)
	b := &Broker{deps: BrokerDeps{DB: db, SurfacePolicy: testSessionPolicy, Now: time.Now}, sessions: map[string]*brokerSession{}, xtreamWrites: writes}
	s := &lazyStreams{db: db, broker: b, protocol: "xtream", grants: xtreamGrants{}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waits := db.Stats().WaitCount
	go s.AppConnections(ctx, "password")
	for db.Stats().WaitCount == waits {
		time.Sleep(time.Millisecond)
	}
	noted := make(chan struct{})
	go func() {
		defer close(noted)
		_ = b.writeXtreamLease(ctx, db, xtreamLeaseWrite{xtreamLeaseKey: xtreamLeaseKey{"other", "film"}, viewer: 2})
	}()
	select {
	case <-noted:
	case <-time.After(mustCome):
		t.Error("it waits for the database of somebody else")
	}
}

// filmHost notes the name under which a film is counted while it opens.
type filmHost struct {
	lazyChannelBackend
	client string
}

func (f *filmHost) OpenFilm(ctx context.Context, _ *core.Viewer, caps core.ClientCaps, open func(context.Context) error) error {
	f.client = caps.ClientID
	return open(ctx)
}

// Live TV finds the film that is being opened among the playbacks: it must not take it for
// another one of the same viewer.
func TestAFilmIsKnownByItsNameWhileItOpens(t *testing.T) {
	world := newLinkWorld(t, "xtream")
	films := &filmHost{}
	films.allowed.Store(true)
	world.servers[0].broker.deps.Live = films
	world.servers[0].want("a film", world.link(t, "film", 0), 200)
	world.servers[0].broker.mu.Lock()
	defer world.servers[0].broker.mu.Unlock()
	for _, playing := range world.servers[0].broker.sessions {
		if playing.clientID != films.client {
			t.Errorf("it plays as %q and opened as %q", playing.clientID, films.client)
		}
	}
	if films.client == "" {
		t.Error("Live TV was not asked")
	}
}
