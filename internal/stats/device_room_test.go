package stats

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/store"
)

// With 512 known devices a new one still gets a number: the one not seen for longest gives
// its place. One that plays keeps it, and no number is given twice.
func TestAFullDeviceListTakesANewOne(t *testing.T) {
	for _, standalone := range []bool{true, false} {
		t.Run(fmt.Sprintf("standalone=%t", standalone), func(t *testing.T) {
			ctx, db := t.Context(), store.OpenTest(t)
			now := time.Now()
			open := func() *Service {
				return New(db, Options{AsyncObservations: standalone, Now: func() time.Time { return now }})
			}
			s := open()
			play := &core.PlaySession{ID: "film", UserID: 1, Key: 1, BytesServed: 100 << 20, StartedAt: now, Client: core.ClientCaps{ClientID: "device-0"}}
			if err := s.Record(ctx, play, false, ""); err != nil {
				t.Fatal(err)
			}
			numbers := map[int64]string{}
			see := func(client string) {
				t.Helper()
				d := s.Dashboard().SeeDevice(client, client, "TV")
				if d.ID < 2 || numbers[d.ID] != "" && numbers[d.ID] != client {
					t.Fatalf("%s got number %d, which was %q", client, d.ID, numbers[d.ID])
				}
				numbers[d.ID] = client
			}
			see("device-0")
			for n := 1; n < 1200; n++ {
				now = now.Add(time.Minute)
				s.Sample(ctx)
				if standalone && n%200 == 0 { // more numbers are fetched meanwhile
					waitUntil(t, func() bool {
						s.dash.devMu.Lock()
						defer s.dash.devMu.Unlock()
						return s.dash.numbersEnd-s.dash.nextDev > maxDevices/2 || s.dash.moreNumbers != 0
					})
				}
				see(fmt.Sprintf("device-%d", n))
			}
			if d := s.Dashboard().Devices(); len(d) != maxDevices || d[0].ID != 1 || d[1].ClientIdentifier != "device-0" {
				t.Errorf("%d devices, first %+v", len(d), d[:2])
			}
			if err := s.Close(ctx); err != nil {
				t.Fatal(err)
			}
			var rows int
			if err := db.QueryRow(`SELECT COUNT(*) FROM stats_device_registry`).Scan(&rows); err != nil || rows != maxDevices {
				t.Errorf("%d rows, %v", rows, err)
			}
			s = open()
			defer s.Close(context.WithoutCancel(ctx))
			see("device-1199")
			see("device-0")
			see("another")
		})
	}
}

func waitUntil(t *testing.T, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(time.Minute); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("not within a minute")
		}
	}
}

// A server took a device off the list while another one still knows it.
func TestADeviceComesBackOnTheOtherServer(t *testing.T) {
	ctx, db := t.Context(), store.OpenTest(t)
	one, other := New(db, Options{}), New(db, Options{})
	defer one.Close(context.WithoutCancel(ctx))
	defer other.Close(context.WithoutCancel(ctx))
	play := &core.PlaySession{ID: "film", UserID: 1, Key: 1, BytesServed: 100 << 20, StartedAt: time.Now(), Client: core.ClientCaps{ClientID: "tv"}}
	if err := one.Record(ctx, play, false, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM stats_device_registry WHERE client_identifier='tv'`); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := one.Record(ctx, play, false, ""); err != nil {
			t.Fatal(err)
		}
	}
	var seen int64
	if err := db.QueryRow(`SELECT last_seen FROM stats_device_registry WHERE client_identifier='tv'`).Scan(&seen); err != nil || seen == 0 {
		t.Errorf("seen %d, %v", seen, err)
	}
}

// What an Xtream app's players left in 0.4.2 goes after the start. Real devices and the
// history stay.
func TestOldPlayersLeaveTheDeviceList(t *testing.T) {
	ctx, db := t.Context(), store.OpenTest(t)
	login, player := "xtream-0123456789abcdef0123456789abcdef", "-0123456789abcdef01234567"
	names := []string{login + player, "6:xtream" + login + player, login, "6:xtream" + login, login + player + "0", "my-" + login + player, "phone"}
	for n, name := range names {
		if _, err := db.Exec(`INSERT INTO stats_device_registry(id,client_identifier,name,platform,created_at) VALUES(?,?,'','',1)`, n+2, name); err != nil {
			t.Fatal(err)
		}
	}
	s := New(db, Options{})
	defer s.Close(context.WithoutCancel(ctx))
	run, stop := context.WithCancel(ctx)
	defer stop()
	go s.Run(run)
	waitUntil(t, func() bool { return len(s.Dashboard().Devices()) == len(names)-1 }) // two gone, and the unnamed one
	var rows int
	if err := db.QueryRow(`SELECT COUNT(*) FROM stats_device_registry WHERE id>3`).Scan(&rows); err != nil || rows != len(names)-2 {
		t.Errorf("%d rows, %v", rows, err)
	}
}
