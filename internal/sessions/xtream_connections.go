package sessions

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/mediacheck"
	"github.com/braedonsaunders/ether/internal/store"
)

func init() {
	store.RegisterAfter("xtream_connections", "sessions", "auth")
	store.Register("xtream_connections", 1, `CREATE TABLE sessions_xtream_connections (
 grant_reference TEXT PRIMARY KEY,
 viewer_id INTEGER NOT NULL REFERENCES auth_users(id) ON DELETE CASCADE,
 target TEXT NOT NULL,
 peer TEXT NOT NULL,
 expires INTEGER NOT NULL
 ); CREATE INDEX sessions_xtream_connections_expiry ON sessions_xtream_connections(expires);`)
	store.Register("xtream_connections", 2, `CREATE TABLE sessions_xtream_connections_counted (
 grant_reference TEXT NOT NULL,
 viewer_id INTEGER NOT NULL REFERENCES auth_users(id) ON DELETE CASCADE,
 target TEXT NOT NULL, peer TEXT NOT NULL, expires INTEGER NOT NULL,
 PRIMARY KEY(grant_reference,target)
 );
 INSERT INTO sessions_xtream_connections_counted SELECT grant_reference,viewer_id,target,peer,expires FROM sessions_xtream_connections;
 DROP TABLE sessions_xtream_connections;
 ALTER TABLE sessions_xtream_connections_counted RENAME TO sessions_xtream_connections;
 CREATE INDEX sessions_xtream_connections_expiry ON sessions_xtream_connections(expires);
 CREATE INDEX sessions_xtream_connections_viewer ON sessions_xtream_connections(viewer_id,expires);`)
	store.Register("xtream_connections", 3, `ALTER TABLE sessions_xtream_connections ADD COLUMN device_id TEXT NOT NULL DEFAULT ''; ALTER TABLE sessions_xtream_connections ADD COLUMN created INTEGER NOT NULL DEFAULT 0; UPDATE sessions_xtream_connections SET created=expires-30000;`)
	store.RegisterViewerTable("xtream_connections", "sessions_xtream_connections", "viewer_id", store.ViewerMergeDrop)
}

const (
	xtreamConnectionTTL       = 30 * time.Second
	xtreamConnectionHeartbeat = 10 * time.Second
)

// Each login/peer/item has one renewable lease. It tells the app and the other servers of a
// cluster what plays, and goes with its playback. It refuses and ends nothing: who may play
// is decided where the channel or film opens. The lease of a link stays that of the place
// the link was given to, and follows its viewer to another network.
func (s *lazyStreams) acquireXtreamConnection(r *http.Request, reference string, viewer int64, place, target, device string) (context.Context, func(), error) {
	peer, target, err := xtreamBinding(r, place, target)
	if err != nil {
		return nil, nil, err
	}
	update := func(ctx context.Context) error {
		return mediacheck.Check(ctx, "lease"+peer, func(ctx context.Context) error {
			_, err := s.renewXtream(ctx, reference, viewer, peer, target, device)
			return err
		})
	}
	if err := update(r.Context()); err != nil {
		return nil, nil, err
	}
	// Renew long file responses as well as HLS segment activity. Cancellation
	// also stops the goroutine; Close waits for it so no process work is orphaned.
	ctx, cancel := context.WithCancel(r.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(xtreamConnectionHeartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if answered(ctx, s.databaseAway, update) != nil {
					cancel()
					return
				}
			}
		}
	}()
	return ctx, func() { cancel(); <-done }, nil
}

// renewXtream counts a playback for another xtreamConnectionTTL. It returns how many streams
// the login itself may have, and fails once the login may not play any more.
func (s *lazyStreams) renewXtream(ctx context.Context, ref string, viewer int64, peer, target, device string) (loginLimit int, err error) {
	_, loginLimit, err = s.xtreamLimits(ctx, s.db, ref, viewer)
	if err != nil {
		return 0, err
	}
	now := s.broker.deps.Now().UnixMilli()
	key := xtreamLeaseKey{ref, target}
	s.broker.mu.Lock()
	for _, playing := range s.broker.sessions {
		if playing.xtreamLease == key {
			playing.xtreamWritten = now
		}
	}
	s.broker.mu.Unlock()
	return loginLimit, s.broker.writeXtreamLease(ctx, s.db, xtreamLeaseWrite{xtreamLeaseKey: key, viewer: viewer,
		peer: peer, device: device, created: now, expires: now + xtreamConnectionTTL.Milliseconds()})
}

func (s *lazyStreams) AppConnections(ctx context.Context, credential string) (int, error) {
	if s.protocol != "xtream" {
		return 0, fmt.Errorf("unavailable")
	}
	ref, viewer, err := s.grants.GrantReference(ctx, "xtream", credential)
	if err != nil || viewer == nil {
		return 0, fmt.Errorf("unauthorized")
	}
	if s.broker.xtreamWrites != nil {
		now := s.broker.deps.Now().UnixMilli()
		rows, err := s.localXtreamLeases(ctx, viewer.ID, now)
		count := 0
		for _, row := range rows {
			if row.ref == ref && row.expires > now {
				count++
			}
		}
		return count, err
	}
	var count int
	err = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions_xtream_connections WHERE grant_reference=? AND viewer_id=? AND expires>?`, ref, viewer.ID, s.broker.deps.Now().UnixMilli()).Scan(&count)
	return count, err
}

func xtreamBinding(r *http.Request, place, target string) (string, string, error) {
	peer, _, err := net.SplitHostPort(r.RemoteAddr)
	if ip, ok := frontend.ClientIP(r.Context()); ok {
		peer = ip.String()
		err = nil
	}
	if err != nil {
		return "", "", fmt.Errorf("invalid stream peer")
	}
	peer = lazyHash(peer)
	return peer, lazyHash(cmp.Or(place, peer) + "/" + target), nil
}

// DefersAppConnectionAdmission lets the playback redirect defer admission
// until its stateless link is followed. Direct archive delivery still admits
// at the authenticated route.
func (s *lazyStreams) DefersAppConnectionAdmission() bool {
	return s.protocol == "xtream" && s.statelessLinks
}

// PrepareAppConnection checks that the login may play, and counts what it asks for.
func (s *lazyStreams) PrepareAppConnection(r *http.Request, credential string, req frontend.PlanRequest) error {
	ref, v, err := s.xtreamConnectionGrant(r.Context(), credential, req)
	if err != nil {
		return err
	}
	peer, target, err := xtreamBinding(r, "", xtreamTarget(req))
	if err != nil {
		return err
	}
	_, err = s.renewXtream(r.Context(), ref, v.ID, peer, target, req.Device.ID)
	return err
}

func xtreamTarget(req frontend.PlanRequest) string {
	return strconv.FormatInt(int64(req.Item), 10) + "/" + req.Channel
}

func (s *lazyStreams) RenewAppConnection(r *http.Request, credential string, req frontend.PlanRequest) (context.Context, func(), error) {
	ref, viewer, err := s.xtreamConnectionGrant(r.Context(), credential, req)
	if err != nil {
		return nil, nil, err
	}
	return s.acquireXtreamConnection(r, ref, viewer.ID, "", xtreamTarget(req), req.Device.ID)
}

func (s *lazyStreams) xtreamConnectionGrant(ctx context.Context, credential string, req frontend.PlanRequest) (string, *core.Viewer, error) {
	if s.protocol != "xtream" || req.Viewer == nil || req.Protocol != s.protocol {
		return "", nil, core.ErrUnauthorized
	}
	ref, v, err := s.grants.GrantReference(ctx, "xtream", credential)
	if err != nil || v == nil || v.ID != req.Viewer.ID {
		return "", nil, core.ErrUnauthorized
	}
	return ref, v, nil
}

// AppConnectionLimit exposes the same effective cap used by durable admission.
func (s *lazyStreams) AppConnectionLimit(ctx context.Context, credential string) (int, error) {
	if s.protocol != "xtream" {
		return 0, core.ErrUnauthorized
	}
	ref, v, err := s.grants.GrantReference(ctx, "xtream", credential)
	if err != nil || v == nil {
		return 0, core.ErrUnauthorized
	}
	viewerLimit, deviceLimit, err := s.xtreamLimits(ctx, s.db, ref, v.ID)
	if err != nil {
		return 0, err
	}
	if viewerLimit == 0 || deviceLimit > 0 && deviceLimit < viewerLimit {
		return deviceLimit, nil
	}
	return viewerLimit, nil
}

type xtreamQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *lazyStreams) xtreamLimits(ctx context.Context, q xtreamQuerier, ref string, id int64) (int, int, error) {
	var viewerLimit, deviceLimit int
	err := q.QueryRowContext(ctx, `SELECT u.stream_limit,g.xtream_stream_limit FROM auth_users u JOIN identity_grants g ON g.viewer_id=u.id WHERE u.id=? AND g.hash=? AND g.surface='xtream' AND g.revoked=0 AND g.expires>? AND u.active=1`, id, ref, s.broker.deps.Now().UnixMilli()).Scan(&viewerLimit, &deviceLimit)
	if err != nil {
		return 0, 0, err
	}
	viewer := &core.Viewer{ID: id, StreamLimit: viewerLimit}
	if s.broker.deps.StreamLimit != nil {
		viewerLimit = s.broker.deps.StreamLimit(viewer)
	} else if viewerLimit < 0 {
		viewerLimit = 0
	}
	return viewerLimit, deviceLimit, nil
}

// awayLeft is how long an app has asked another server for nothing of a playback when that
// counts as left there. A request that is under way renews its lease every
// xtreamConnectionHeartbeat.
const awayLeft = 22 * time.Second

// LeftAway lists what an Xtream login plays from the same address on other servers.
func (b *Broker) LeftAway(ctx context.Context, viewer int64, caps core.ClientCaps) (left []core.FilmLeaver) {
	if b.cluster == nil || caps.Protocol != "xtream" || caps.App == "" {
		return nil
	}
	now := b.deps.Now()
	rows, err := b.deps.DB.QueryContext(ctx, `SELECT device_id,expires FROM sessions_xtream_connections WHERE viewer_id=? AND peer=? AND expires>?`,
		viewer, lazyHash(caps.ClientIP), now.UnixMilli())
	if err != nil {
		return nil
	}
	defer rows.Close()
	for rows.Next() {
		var device string
		var expires int64
		if rows.Scan(&device, &expires) != nil {
			return nil
		}
		if !strings.HasPrefix(device, caps.App+"-") || device == caps.ClientID || b.playsHere(viewer, device) {
			continue
		}
		asked := time.UnixMilli(expires).Add(-xtreamConnectionTTL)
		left = append(left, core.FilmLeaver{ID: device, Client: device, App: caps.App, LeftIn: max(awayLeft-now.Sub(asked), 0)})
	}
	return left
}

func (b *Broker) playsHere(viewer int64, device string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, s := range b.sessions {
		if s.public.ViewerID == viewer && s.public.Protocol == "xtream" && s.public.Device.ID == device {
			return true
		}
	}
	return false
}

// EndLeftAway ends such a playback, unless its viewer has come back meanwhile.
func (b *Broker) EndLeftAway(ctx context.Context, viewer int64, caps core.ClientCaps, device string) bool {
	u, err := b.deps.ActiveViewer(ctx, viewer)
	if err != nil {
		return false
	}
	access := frontend.SessionAccess{Viewer: u, Protocol: "xtream", Device: core.Device{ID: device}}
	streams, err := b.Sessions(ctx, access)
	if err != nil {
		return false
	}
	if !slices.ContainsFunc(b.LeftAway(ctx, viewer, caps), func(l core.FilmLeaver) bool { return l.ID == device && l.LeftIn <= 0 }) {
		return false
	}
	ended := false
	for _, stream := range streams {
		if stream.Protocol == "xtream" && stream.Device.ID == device && b.Stop(ctx, access, stream.ID) == nil {
			ended = true
		}
	}
	return ended
}
