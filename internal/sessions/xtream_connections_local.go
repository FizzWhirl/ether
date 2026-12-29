package sessions

import (
	"context"
	"database/sql"
	"time"
)

type xtreamLeaseKey struct {
	ref, target string
}

type xtreamLeaseWrite struct {
	xtreamLeaseKey
	viewer           int64
	peer, device     string
	created, expires int64
	drop             bool
}

func (s *lazyStreams) localXtreamLeases(ctx context.Context, viewer, now int64) (map[xtreamLeaseKey]xtreamLeaseWrite, error) {
	pending := s.broker.xtreamWrites.PendingValues()
	rows, err := s.db.QueryContext(ctx, `SELECT c.grant_reference,c.target,c.peer,c.device_id,c.created,c.expires
FROM sessions_xtream_connections c JOIN identity_grants g ON g.hash=c.grant_reference
WHERE c.viewer_id=? AND g.revoked=0 AND g.expires>?`, viewer, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	leases := make(map[xtreamLeaseKey]xtreamLeaseWrite)
	for rows.Next() {
		row := xtreamLeaseWrite{viewer: viewer}
		if err = rows.Scan(&row.ref, &row.target, &row.peer, &row.device, &row.created, &row.expires); err != nil {
			return nil, err
		}
		leases[row.xtreamLeaseKey] = row
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	for _, row := range pending {
		if row.viewer != viewer {
			continue
		}
		if row.drop {
			delete(leases, row.xtreamLeaseKey)
			continue
		}
		// Another grant can have been revoked since its pending admission.
		var valid bool
		if err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM identity_grants WHERE hash=? AND viewer_id=? AND revoked=0 AND expires>?)`, row.ref, viewer, now).Scan(&valid); err != nil {
			return nil, err
		}
		if valid {
			leases[row.xtreamLeaseKey] = row
		}
	}
	return leases, nil
}

// writeXtreamLease stores or drops a lease. Nothing waits for it: it only counts.
func (b *Broker) writeXtreamLease(ctx context.Context, db *sql.DB, row xtreamLeaseWrite) error {
	if b.xtreamWrites == nil || db != b.deps.DB {
		return saveXtreamLease(ctx, db, row)
	}
	b.xtreamWriteMu.Lock()
	defer b.xtreamWriteMu.Unlock()
	if row.drop {
		if later, ok := b.xtreamWrites.Pending(row.xtreamLeaseKey); ok && !later.drop && later.created > row.created {
			return nil
		}
	}
	b.xtreamWrites.Enqueue(row.xtreamLeaseKey, row)
	return nil
}

// dropXtreamLeaseLocked ends the lease of a playback that is over, unless another one has it
// by now, here or on another server: only what this playback wrote goes. Caller holds b.mu.
func (b *Broker) dropXtreamLeaseLocked(s *brokerSession) {
	if b.deps.DB == nil || s.xtreamLease == (xtreamLeaseKey{}) {
		return
	}
	for _, other := range b.sessions {
		if other != s && other.xtreamLease == s.xtreamLease {
			return
		}
	}
	row := xtreamLeaseWrite{xtreamLeaseKey: s.xtreamLease, viewer: s.public.ViewerID, created: s.xtreamWritten, drop: true}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := b.writeXtreamLease(ctx, b.deps.DB, row); err != nil && b.deps.OnEventError != nil {
			b.deps.OnEventError(err)
		}
	}()
}

func saveXtreamLease(ctx context.Context, db *sql.DB, row xtreamLeaseWrite) error {
	if row.drop {
		_, err := db.ExecContext(ctx, `DELETE FROM sessions_xtream_connections WHERE grant_reference=? AND target=? AND created<=?`, row.ref, row.target, row.created)
		return err
	}
	_, err := db.ExecContext(ctx, `INSERT INTO sessions_xtream_connections(grant_reference,viewer_id,target,peer,expires,device_id,created)
VALUES(?,?,?,?,?,?,?) ON CONFLICT(grant_reference,target) DO UPDATE SET peer=excluded.peer,expires=excluded.expires,device_id=excluded.device_id,created=excluded.created`,
		row.ref, row.viewer, row.target, row.peer, row.expires, row.device, row.created)
	return err
}
