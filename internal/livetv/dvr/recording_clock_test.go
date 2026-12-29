package dvr

import (
	"database/sql"
	"os"
	"slices"
	"testing"

	"github.com/braedonsaunders/ether/internal/store"
)

func TestLegacyRecordingClockUpgradeAndCache(t *testing.T) {
	ctx := t.Context()
	old := store.WithMigrationCeiling(ctx, map[string]int{component: 13})
	var db *sql.DB
	var err error
	if url := os.Getenv(store.TestPostgresEnv); url != "" {
		db, err = store.OpenTestPostgres(old, url)
	} else {
		db, err = store.Open(old, t.TempDir())
	}
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := NewStore(db, nil)
	cut := Recording{ID: "cut", JobID: "cut", Path: "cut.ts", UserID: 1,
		Status: JobCompleted, SizeBytes: 1880, DurationMS: 4000, Gaps: 1}
	whole := Recording{ID: "whole", JobID: "whole", Path: "whole.ts", UserID: 1,
		Status: JobCompleted, SizeBytes: 1880, DurationMS: 4000}
	for _, rec := range []*Recording{&cut, &whole} {
		if err := s.SaveRecording(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(ctx, "DELETE FROM livetv_dvr_projection"); err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	projected, err := s.PendingProjection(ctx, "")
	if err != nil || len(projected) != 1 || projected[0].Recording.ID != cut.ID {
		t.Fatalf("legacy recordings queued after upgrade: %+v, %v", projected, err)
	}
	clock := RecordingClock{Size: cut.SizeBytes, MTime: 42, Spans: []RecordingSpan{{Offset: 940, Delta: -90000}}}
	if err := s.SaveRecordingClock(ctx, cut, clock); err != nil {
		t.Fatal(err)
	}
	rec, err := s.Recording(ctx, cut.ID)
	if err != nil || rec.ClockRepair == nil || rec.ClockRepair.Size != clock.Size || rec.ClockRepair.MTime != clock.MTime ||
		!slices.Equal(rec.ClockRepair.Spans, clock.Spans) || rec.Gaps != cut.Gaps || rec.DurationMS != cut.DurationMS {
		t.Fatalf("reading the cached clock: %+v, %v", rec, err)
	}
}
