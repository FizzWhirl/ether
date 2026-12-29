package stats

import (
	"context"
	"hash/maphash"
	"regexp"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/hoststat"
)

// Dashboard keeps this node's Plex Dashboard series in memory. Production
// device identities are backed by the durable registry; embedded instances
// without a registry retain process-local identities. Series include
// per-second bandwidth, and completed-play counts. Clustered nodes each
// keep their own rings; there is no request pin, so a client reads the
// node it connected to. Request paths only walk the requested buckets.
type Dashboard struct {
	now func() time.Time
	loc *time.Location

	devMu              sync.Mutex
	deviceWrites       [64]sync.Mutex
	registry           *deviceRegistry
	nextDev            int64
	numbersEnd         int64 // the first number a standalone server has not reserved
	moreNumbers        int64 // where the next reserved ones begin, 0 while there are none
	reserving          bool
	unnumbered         bool // the local numbers are not reserved yet
	byClient           map[string]*Device
	byID               map[int64]*Device
	seen               map[int64]int64 // when each was last heard of
	accounts           map[int64]string
	onDeviceRegistered atomic.Pointer[func(Device)]

	mu        sync.Mutex
	bandwidth map[int]*bwTier
	media     map[int]*mediaTier
}

// SetOnDeviceRegistered installs an optional non-blocking observer notified
// when a previously unseen client identifier is registered.
func (d *Dashboard) SetOnDeviceRegistered(fn func(Device)) {
	if d == nil {
		return
	}
	if fn == nil {
		d.onDeviceRegistered.Store(nil)
		return
	}
	d.onDeviceRegistered.Store(&fn)
}

func (d *Dashboard) notifyDeviceRegistered(dev Device) {
	if d == nil || dev.ClientIdentifier == "" {
		return
	}
	if fn := d.onDeviceRegistered.Load(); fn != nil && *fn != nil {
		(*fn)(dev)
	}
}

type Device = frontend.StatisticsDevice
type BandwidthRow = frontend.StatisticsBandwidthRow
type MediaRow = frontend.StatisticsMediaRow
type Query = frontend.StatisticsQuery
type Page = frontend.StatisticsPage
type AccountRef = frontend.StatisticsAccountRef

type bwSeriesKey struct {
	account, device int64
	lan             int
}

type mediaSeriesKey struct {
	account, device int64
	metadataType    int
}

type mediaVal struct {
	count, duration int64
}

type bwBucket struct {
	at   int64
	rows map[bwSeriesKey]int64
}

type mediaBucket struct {
	at   int64
	rows map[mediaSeriesKey]mediaVal
}

func bwSecond(b bwBucket) int64 { return b.at }

func mediaSecond(b mediaBucket) int64 { return b.at }

type bwTier struct {
	span    int
	buckets []bwBucket
}

type mediaTier struct {
	span    int
	buckets []mediaBucket
}

var dashCaps = map[int]int{
	hoststat.SpanSec:   3600,
	hoststat.SpanHour:  24 * 14,
	hoststat.SpanDay:   90,
	hoststat.SpanWeek:  52,
	hoststat.SpanMonth: 24,
	hoststat.SpanYear:  10,
}

var dashOrder = []int{hoststat.SpanSec, hoststat.SpanHour, hoststat.SpanDay, hoststat.SpanWeek, hoststat.SpanMonth, hoststat.SpanYear}

// DashboardOptions configure the clock (tests).
type DashboardOptions struct {
	Now func() time.Time
	Loc *time.Location
}

// NewDashboard creates the anonymous device (id 1) the way a PMS does at start.
func NewDashboard(opts DashboardOptions) *Dashboard {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Loc == nil {
		opts.Loc = time.Local
	}
	d := &Dashboard{
		now:       opts.Now,
		loc:       opts.Loc,
		nextDev:   1,
		byClient:  map[string]*Device{},
		byID:      map[int64]*Device{},
		seen:      map[int64]int64{},
		accounts:  map[int64]string{},
		bandwidth: map[int]*bwTier{},
		media:     map[int]*mediaTier{},
	}
	for _, span := range dashOrder {
		d.bandwidth[span] = &bwTier{span: span}
		d.media[span] = &mediaTier{span: span}
	}
	anon := &Device{ID: 1, CreatedAt: opts.Now().Unix()}
	d.nextDev = 2
	d.byClient[""] = anon
	d.byID[1] = anon
	return d
}

var deviceHashSeed = maphash.MakeSeed()

// SeeDevice records or updates a client. An empty client identifier is device 1.
func (d *Dashboard) SeeDevice(clientID, name, platform string) Device {
	return d.seeDeviceContext(context.Background(), clientID, name, platform)
}

func (d *Dashboard) seeDeviceContext(ctx context.Context, clientID, name, platform string) Device {
	// Shared databases allocate IDs durably. The client stripe keeps
	// two observations of the same client ordered without holding devMu.
	slot := maphash.String(deviceHashSeed, clientID) % uint64(len(d.deviceWrites))
	write := &d.deviceWrites[slot]
	write.Lock()
	dev, created := d.seeDevice(ctx, clientID, name, platform)
	write.Unlock()
	if created {
		d.notifyDeviceRegistered(dev)
	}
	return dev
}

// ObserveDevice records activity without waiting for a durable device ID.
// Playback and history callers that need that ID still use SeeDevice.
func (d *Dashboard) ObserveDevice(clientID, name, platform string) {
	if d.registry == nil || d.registry.localWrites != nil {
		d.SeeDevice(clientID, name, platform)
		return
	}
	if d.devMu.TryLock() {
		dev := d.byClient[clientID]
		unchanged := dev != nil && (name == "" || name == dev.Name) && (platform == "" || platform == dev.Platform)
		d.devMu.Unlock()
		if unchanged {
			return
		}
	}
	d.registry.start()
	select {
	case <-d.registry.stop:
	case d.registry.observed <- func() { d.SeeDevice(clientID, name, platform) }:
	default: // Device activity is retried by the next request from this client.
	}
}

const maxDevices = 512

// loadDevices reads the known players and, on a standalone server, reserves
// the numbers for new ones.
func (d *Dashboard) loadDevices(ctx context.Context) error {
	devices, seen, err := d.registry.load(ctx)
	if err != nil {
		return err
	}
	local := d.registry.localWrites != nil
	var next int64
	if local {
		if next, err = d.registry.reserveLocalIDs(ctx); err != nil {
			return err
		}
	}
	d.devMu.Lock()
	defer d.devMu.Unlock()
	for _, device := range devices {
		if device.CreatedAt == 0 {
			device.CreatedAt = d.now().Unix()
			d.registry.update(device)
		}
		d.byClient[device.ClientIdentifier] = &device
		d.byID[device.ID] = &device
		d.seen[device.ID] = seen[device.ID]
	}
	if local {
		d.nextDev, d.numbersEnd, d.unnumbered = next, next+maxDevices, false
	}
	return nil
}

func (d *Dashboard) seeDevice(ctx context.Context, clientID, name, platform string) (Device, bool) {
	d.devMu.Lock()
	if dev, ok := d.byClient[clientID]; ok {
		changed := name != "" && name != dev.Name || platform != "" && platform != dev.Platform
		if name != "" {
			dev.Name = name
		}
		if platform != "" {
			dev.Platform = platform
		}
		snapshot := *dev
		d.seen[dev.ID] = d.now().Unix()
		d.devMu.Unlock()
		if changed && d.registry != nil {
			d.registry.update(snapshot)
		}
		return snapshot, false
	}
	if d.registry != nil && d.registry.localWrites == nil {
		d.devMu.Unlock()
		dev, err := d.registry.allocate(ctx, Device{ClientIdentifier: clientID, Name: name, Platform: platform, CreatedAt: d.now().Unix()})
		if err != nil {
			return Device{ClientIdentifier: clientID, Name: name, Platform: platform}, false
		}
		d.devMu.Lock()
		defer d.devMu.Unlock()
		if dev.ID == 1 {
			return *d.byID[1], false
		}
		d.roomLocked()
		d.byClient[clientID] = &dev
		d.byID[dev.ID] = &dev
		d.seen[dev.ID] = d.now().Unix()
		return dev, true
	}
	defer d.devMu.Unlock()
	if d.unnumbered || !d.numberLocked() {
		return Device{ClientIdentifier: clientID, Name: name, Platform: platform}, false
	}
	if !d.roomLocked() {
		return *d.byID[1], false
	}
	dev := &Device{ID: d.nextDev, ClientIdentifier: clientID, Name: name, Platform: platform, CreatedAt: d.now().Unix()}
	d.nextDev++
	d.byClient[clientID] = dev
	d.byID[dev.ID] = dev
	d.seen[dev.ID] = dev.CreatedAt
	if d.registry != nil {
		d.registry.update(*dev)
	}
	return *dev, true
}

// roomLocked makes room for one more device: the one not seen for longest gives its place.
// One that plays, or was seen in the last minute, keeps it. Caller holds devMu.
func (d *Dashboard) roomLocked() bool {
	for len(d.byID) >= maxDevices {
		oldest := int64(0)
		for id := range d.byID {
			if id != 1 && (oldest == 0 || d.seen[id] < d.seen[oldest] || d.seen[id] == d.seen[oldest] && id < oldest) {
				oldest = id
			}
		}
		if oldest == 0 || d.now().Unix()-d.seen[oldest] < 60 {
			return false
		}
		d.forgetLocked(d.byID[oldest])
		if d.registry != nil && d.registry.localWrites != nil {
			d.registry.update(Device{ID: oldest}) // out of the table too
		}
	}
	return true
}

func (d *Dashboard) forgetLocked(dev *Device) {
	delete(d.byClient, dev.ClientIdentifier)
	delete(d.byID, dev.ID)
	delete(d.seen, dev.ID)
}

// forget lets a client that another server took off the list be numbered anew.
func (d *Dashboard) forget(clientID string) {
	d.devMu.Lock()
	defer d.devMu.Unlock()
	if dev := d.byClient[clientID]; dev != nil && dev.ID != 1 {
		d.forgetLocked(dev)
	}
}

// touch notes that these clients play.
func (d *Dashboard) touch(clients []string) {
	d.devMu.Lock()
	defer d.devMu.Unlock()
	for _, client := range clients {
		if dev := d.byClient[client]; dev != nil {
			d.seen[dev.ID] = d.now().Unix()
		}
	}
}

// numberLocked reports whether a standalone server has a number for a new device. It
// reserves more ahead of time, so nobody waits for the database. Caller holds devMu.
func (d *Dashboard) numberLocked() bool {
	if d.registry == nil || d.registry.localWrites == nil {
		return true
	}
	if d.nextDev >= d.numbersEnd && d.moreNumbers != 0 {
		d.nextDev, d.numbersEnd, d.moreNumbers = d.moreNumbers, d.moreNumbers+maxDevices, 0
	}
	if d.numbersEnd-d.nextDev <= maxDevices/2 && d.moreNumbers == 0 && !d.reserving {
		d.registry.start()
		select {
		case d.registry.observed <- d.reserveMore:
			d.reserving = true
		default: // the next new device tries again
		}
	}
	return d.nextDev < d.numbersEnd
}

func (d *Dashboard) reserveMore() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	next, err := d.registry.reserveLocalIDs(ctx)
	d.devMu.Lock()
	defer d.devMu.Unlock()
	d.reserving = false
	if err == nil {
		d.moreNumbers = next
	}
}

// oldPlayer is how an Xtream app's player was called for each channel and film up to
// 0.4.3-beta.1. Each of them was a device of its own; now the sign-in is one.
var oldPlayer = regexp.MustCompile(`^(?:6:xtream)?xtream-[0-9a-f]{32}-[0-9a-f]{24}$`)

// dropOldPlayers takes them off the list. The history keeps them.
func (d *Dashboard) dropOldPlayers(ctx context.Context) error {
	if d.registry == nil {
		return nil
	}
	if err := d.registry.dropOldPlayers(ctx); err != nil {
		return err
	}
	d.devMu.Lock()
	defer d.devMu.Unlock()
	for client, dev := range d.byClient {
		if oldPlayer.MatchString(client) {
			d.forgetLocked(dev)
		}
	}
	return nil
}

// Devices lists every device this process has seen, id order.
func (d *Dashboard) Devices() []Device {
	d.devMu.Lock()
	defer d.devMu.Unlock()
	out := make([]Device, 0, len(d.byID))
	for _, dev := range d.byID {
		out = append(out, *dev)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Device returns one row by numeric id.
func (d *Dashboard) Device(id int64) (Device, bool) {
	d.devMu.Lock()
	defer d.devMu.Unlock()
	dev, ok := d.byID[id]
	if !ok {
		return Device{}, false
	}
	return *dev, true
}

// RecordBytes adds client-facing playback bytes to the per-second series.
func (d *Dashboard) RecordBytes(accountID int64, accountName, clientID, deviceName, platform string, lan bool, n int64) {
	if n <= 0 {
		return
	}
	d.devMu.Lock()
	if accountName != "" {
		d.accounts[accountID] = accountName
	}
	d.devMu.Unlock()
	dev := d.SeeDevice(clientID, deviceName, platform)
	lanN := 0
	if lan {
		lanN = 1
	}
	now := d.now()
	key := bwSeriesKey{account: accountID, device: dev.ID, lan: lanN}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, span := range []int{hoststat.SpanSec, hoststat.SpanHour, hoststat.SpanDay, hoststat.SpanWeek, hoststat.SpanMonth, hoststat.SpanYear} {
		d.addBWLocked(span, now, key, n)
	}
}

// RecordPlay counts one completed play into the media series. durationSec is
// the item's length in seconds (PMS StatisticsMedia duration), summed per bucket.
func (d *Dashboard) RecordPlay(accountID int64, accountName, clientID string, metadataType int, durationSec int64) {
	if metadataType <= 0 {
		return
	}
	if durationSec < 0 {
		durationSec = 0
	}
	d.devMu.Lock()
	if accountName != "" {
		d.accounts[accountID] = accountName
	}
	d.devMu.Unlock()
	dev := d.SeeDevice(clientID, "", "")
	now := d.now()
	key := mediaSeriesKey{account: accountID, device: dev.ID, metadataType: metadataType}
	d.mu.Lock()
	defer d.mu.Unlock()
	// Media keeps hour and coarser, not per-second.
	for _, span := range []int{hoststat.SpanHour, hoststat.SpanDay, hoststat.SpanWeek, hoststat.SpanMonth, hoststat.SpanYear} {
		d.addMediaLocked(span, now, key, durationSec)
	}
}

func (d *Dashboard) addBWLocked(span int, now time.Time, key bwSeriesKey, n int64) {
	tier := d.bandwidth[span]
	if tier == nil {
		return
	}
	at := hoststat.BucketStart(now, span, d.loc).Unix()
	i, found := hoststat.BucketIndex(tier.buckets, at, bwSecond)
	if found {
		tier.buckets[i].rows[key] += n
	} else {
		b := bwBucket{at: at, rows: map[bwSeriesKey]int64{key: n}}
		tier.buckets = slices.Insert(tier.buckets, i, b)
	}
	d.dropOldBWLocked(span)
}

func (d *Dashboard) dropOldBWLocked(span int) {
	tier := d.bandwidth[span]
	if span == hoststat.SpanSec {
		tier.buckets = hoststat.RetainSecondBuckets(tier.buckets, d.now(), bwSecond)
		return
	}
	capN := dashCaps[span]
	if len(tier.buckets) > capN {
		tier.buckets = tier.buckets[len(tier.buckets)-capN:]
	}
}

func (d *Dashboard) addMediaLocked(span int, now time.Time, key mediaSeriesKey, durationSec int64) {
	tier := d.media[span]
	if tier == nil {
		return
	}
	at := hoststat.BucketStart(now, span, d.loc).Unix()
	i, found := hoststat.BucketIndex(tier.buckets, at, mediaSecond)
	if found {
		v := tier.buckets[i].rows[key]
		v.count++
		v.duration += durationSec
		tier.buckets[i].rows[key] = v
	} else {
		b := mediaBucket{at: at, rows: map[mediaSeriesKey]mediaVal{key: {count: 1, duration: durationSec}}}
		tier.buckets = slices.Insert(tier.buckets, i, b)
	}
	d.dropOldMediaLocked(span)
}

func (d *Dashboard) dropOldMediaLocked(span int) {
	tier := d.media[span]
	capN := dashCaps[span]
	if len(tier.buckets) > capN {
		tier.buckets = tier.buckets[len(tier.buckets)-capN:]
	}
}

// Bandwidth returns the filtered, paged bandwidth series.
func (d *Dashboard) Bandwidth(q Query) Page {
	d.mu.Lock()
	var rows []BandwidthRow
	for _, span := range q.Timespans {
		tier := d.bandwidth[span]
		if tier == nil {
			continue
		}
		if span == hoststat.SpanSec {
			tier.buckets = hoststat.RetainSecondBuckets(tier.buckets, d.now(), bwSecond)
		}
		lo, hi := bwBucketRange(tier.buckets, q)
		for _, b := range tier.buckets[lo:hi] {
			if !matchAt(q, b.at) {
				continue
			}
			for key, n := range b.rows {
				if !matchIDs(q, key.account, key.device, key.lan) {
					continue
				}
				rows = append(rows, BandwidthRow{AccountID: key.account, DeviceID: key.device, Timespan: span, At: b.at, Lan: key.lan, Bytes: n})
			}
		}
	}
	d.mu.Unlock()
	sortBandwidth(rows, q.Sort, q.Desc)
	total := len(rows)
	rows = pageRows(rows, q.Offset, q.Limit, q.HasLimit)
	d.devMu.Lock()
	page := Page{Rows: rows, Devices: d.lookupDevices(rows), Accounts: d.lookupAccounts(rows), TotalSize: total}
	d.devMu.Unlock()
	return page
}

// Media returns the filtered, paged completed-play series.
func (d *Dashboard) Media(q Query) Page {
	d.mu.Lock()
	var rows []MediaRow
	for _, span := range q.Timespans {
		tier := d.media[span]
		if tier == nil {
			continue
		}
		lo, hi := mediaBucketRange(tier.buckets, q)
		for _, b := range tier.buckets[lo:hi] {
			if !matchAt(q, b.at) {
				continue
			}
			for key, v := range b.rows {
				if !matchIDs(q, key.account, key.device, -1) {
					continue
				}
				rows = append(rows, MediaRow{AccountID: key.account, DeviceID: key.device, Timespan: span, At: b.at, MetadataType: key.metadataType, Count: v.count, Duration: v.duration})
			}
		}
	}
	d.mu.Unlock()
	sortMedia(rows, q.Sort, q.Desc)
	total := len(rows)
	rows = pageRows(rows, q.Offset, q.Limit, q.HasLimit)
	d.devMu.Lock()
	page := Page{Media: rows, Devices: d.lookupMediaDevices(rows), Accounts: d.lookupMediaAccounts(rows), TotalSize: total}
	d.devMu.Unlock()
	return page
}

func bwBucketRange(buckets []bwBucket, q Query) (int, int) {
	return atRange(len(buckets), q, func(i int) int64 { return buckets[i].at })
}

func mediaBucketRange(buckets []mediaBucket, q Query) (int, int) {
	return atRange(len(buckets), q, func(i int) int64 { return buckets[i].at })
}

func atRange(n int, q Query, at func(int) int64) (int, int) {
	if n == 0 {
		return 0, 0
	}
	if q.HasExact {
		i := sort.Search(n, func(i int) bool { return at(i) >= q.ExactAt })
		if i < n && at(i) == q.ExactAt {
			return i, i + 1
		}
		return 0, 0
	}
	lo, hi := 0, n
	if q.HasAtMin {
		lo = sort.Search(n, func(i int) bool { return at(i) >= q.AtMin })
	}
	if q.HasAtMax {
		hi = sort.Search(n, func(i int) bool { return at(i) > q.AtMax })
	}
	if lo > hi {
		return 0, 0
	}
	return lo, hi
}

func matchAt(q Query, at int64) bool {
	if q.HasExact && at != q.ExactAt {
		return false
	}
	if q.HasAtMin && at < q.AtMin {
		return false
	}
	if q.HasAtMax && at > q.AtMax {
		return false
	}
	return true
}

func matchIDs(q Query, account, device int64, lan int) bool {
	if q.HasAccount && account != q.AccountID {
		return false
	}
	if q.HasDevice && device != q.DeviceID {
		return false
	}
	if q.HasLan && lan >= 0 && lan != q.Lan {
		return false
	}
	return true
}

func (d *Dashboard) lookupDevices(rows []BandwidthRow) []Device {
	seen := map[int64]bool{}
	var out []Device
	for _, row := range rows {
		if seen[row.DeviceID] {
			continue
		}
		seen[row.DeviceID] = true
		if dev, ok := d.byID[row.DeviceID]; ok {
			out = append(out, *dev)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (d *Dashboard) lookupMediaDevices(rows []MediaRow) []Device {
	seen := map[int64]bool{}
	var out []Device
	for _, row := range rows {
		if seen[row.DeviceID] {
			continue
		}
		seen[row.DeviceID] = true
		if dev, ok := d.byID[row.DeviceID]; ok {
			out = append(out, *dev)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (d *Dashboard) lookupAccounts(rows []BandwidthRow) []AccountRef {
	seen := map[int64]bool{}
	var out []AccountRef
	for _, row := range rows {
		if seen[row.AccountID] {
			continue
		}
		seen[row.AccountID] = true
		out = append(out, AccountRef{ID: row.AccountID, Name: d.accounts[row.AccountID]})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (d *Dashboard) lookupMediaAccounts(rows []MediaRow) []AccountRef {
	seen := map[int64]bool{}
	var out []AccountRef
	for _, row := range rows {
		if seen[row.AccountID] {
			continue
		}
		seen[row.AccountID] = true
		out = append(out, AccountRef{ID: row.AccountID, Name: d.accounts[row.AccountID]})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func pageRows[T any](rows []T, offset, limit int, hasLimit bool) []T {
	if offset < 0 {
		offset = 0
	}
	if hasLimit && limit <= 0 {
		return nil
	}
	if offset >= len(rows) {
		return nil
	}
	rows = rows[offset:]
	if hasLimit && len(rows) > limit {
		rows = rows[:limit]
	}
	return rows
}

func sortBandwidth(rows []BandwidthRow, key string, desc bool) {
	less := func(i, j int) bool {
		a, b := rows[i], rows[j]
		var cmp int
		switch key {
		case "accountID":
			cmp = cmpI64(a.AccountID, b.AccountID)
		case "deviceID":
			cmp = cmpI64(a.DeviceID, b.DeviceID)
		case "timespan":
			cmp = cmpI64(int64(a.Timespan), int64(b.Timespan))
		case "lan":
			cmp = cmpI64(int64(a.Lan), int64(b.Lan))
		case "bytes":
			cmp = cmpI64(a.Bytes, b.Bytes)
		default:
			cmp = cmpI64(a.At, b.At)
		}
		if cmp == 0 {
			cmp = compareBucketIdentity(
				[5]int64{a.At, a.AccountID, a.DeviceID, int64(a.Timespan), int64(a.Lan)},
				[5]int64{b.At, b.AccountID, b.DeviceID, int64(b.Timespan), int64(b.Lan)},
			)
		}
		if desc {
			return cmp > 0
		}
		return cmp < 0
	}
	sort.SliceStable(rows, less)
}

func sortMedia(rows []MediaRow, key string, desc bool) {
	less := func(i, j int) bool {
		a, b := rows[i], rows[j]
		var cmp int
		switch key {
		case "accountID":
			cmp = cmpI64(a.AccountID, b.AccountID)
		case "deviceID":
			cmp = cmpI64(a.DeviceID, b.DeviceID)
		case "timespan":
			cmp = cmpI64(int64(a.Timespan), int64(b.Timespan))
		case "count":
			cmp = cmpI64(a.Count, b.Count)
		case "duration":
			cmp = cmpI64(a.Duration, b.Duration)
		default:
			cmp = cmpI64(a.At, b.At)
		}
		if cmp == 0 {
			cmp = compareBucketIdentity(
				[5]int64{a.At, a.AccountID, a.DeviceID, int64(a.Timespan), int64(a.MetadataType)},
				[5]int64{b.At, b.AccountID, b.DeviceID, int64(b.Timespan), int64(b.MetadataType)},
			)
		}
		if desc {
			return cmp > 0
		}
		return cmp < 0
	}
	sort.SliceStable(rows, less)
}

func compareBucketIdentity(a, b [5]int64) int {
	return slices.Compare(a[:], b[:])
}

func cmpI64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}
