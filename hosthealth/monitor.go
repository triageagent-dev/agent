// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"

	"github.com/triageagent-dev/agent/push"
)

const (
	// DefaultInterval is how often the computer is read.
	DefaultInterval = 15 * time.Minute
	// repeatEvery is how often an unchanged finding is reported again.
	repeatEvery = 24 * time.Hour
	// retryEvery is how often findings that could not be sent are tried.
	retryEvery = 30 * time.Second
	// pokeSettle collects the events that arrive together before the
	// computer is read for them.
	pokeSettle = 10 * time.Second
	// pokeGap is the least time between two readings a fault asks for: a
	// failing disk logs without end.
	pokeGap = 5 * time.Minute
	// firstUsageAfter is how long after the start the computer is read a
	// second time.
	firstUsageAfter = time.Minute
	// confirmAfter is how many retry ticks one connection must outlive
	// before a finding sent on it counts as delivered: longer than it takes
	// to notice a connection that died while the computer slept. Ticks, not
	// clock time, since a sleeping computer's clock runs on.
	confirmAfter = 6
)

// Options configures a Monitor.
type Options struct {
	Collect Collector
	// Interval is DefaultInterval when zero.
	Interval time.Duration
	// HistoryPath keeps the daily values; empty keeps them in memory.
	HistoryPath string
	// Send reports a finding and says whether it was taken. A finding not
	// taken is tried again.
	Send func(Finding) bool
	// Link numbers the connection Send uses and reports whether it is up.
	// Nil counts a taken finding as delivered at once.
	Link func() (connection uint64, up bool)
	// Service names the application of a service by its display name.
	Service ServiceName
	// Mark starts the note of a check that did not read this computer.
	Mark string
	Log  logr.Logger
	Now  func() time.Time
}

type inflight struct {
	finding    Finding
	connection uint64
	ticks      int
}

// Monitor reads the computer on a timer, reports findings and, as a
// push.AppSource, offers each hardware component as an application.
type Monitor struct {
	opts    Options
	history *History
	pending []Finding
	// inflight holds findings sent and not yet counted as delivered.
	inflight map[string]inflight

	poke chan struct{}
	// settle and gap are pokeSettle and pokeGap, shorter in tests.
	settle, gap time.Duration

	mu sync.Mutex
	// counts is what the applications did since the last reading.
	counts     map[string]float64
	components map[string]push.AppEvent
	changed    chan struct{}

	// load and loadAt are the reading before this one: the processor and
	// the network are told from the difference.
	load   *Load
	loadAt time.Time

	// began is set by the first reading. beatAt is the last beat, downSince
	// when the core was lost, boot when the system started.
	began                   bool
	beatAt, downSince, boot time.Time
	// emitted is signalled each time Watch has handed over what changed.
	emitted chan struct{}
}

var _ push.AppSource = (*Monitor)(nil)

// New returns a Monitor with the history at o.HistoryPath.
func New(o Options) *Monitor {
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	h, err := LoadHistory(o.HistoryPath)
	if err != nil {
		o.Log.Error(err, "the health history is unreadable; starting a new one")
	}
	return &Monitor{opts: o, history: h, components: map[string]push.AppEvent{},
		inflight: map[string]inflight{}, changed: make(chan struct{}, 1), poke: make(chan struct{}, 1), emitted: make(chan struct{}, 1),
		settle: pokeSettle, gap: pokeGap}
}

// Poke asks for a reading soon: a fault was just logged. Faults that follow
// one another share a reading.
func (m *Monitor) Poke() {
	select {
	case m.poke <- struct{}{}:
	default:
	}
}

// Count adds one thing an application did, such as AppErrors, to its day.
// The next reading judges the day.
func (m *Monitor) Count(app, what string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.counts == nil {
		m.counts = map[string]float64{}
	}
	m.counts[appSeries(app, what)]++
}

// Run reads the computer now and every interval until ctx ends.
func (m *Monitor) Run(ctx context.Context) error {
	read := time.NewTicker(m.opts.Interval)
	defer read.Stop()
	retry := time.NewTicker(retryEvery)
	defer retry.Stop()
	var asked <-chan time.Time
	var last time.Time // the last reading a fault asked for
	// The processor and the network are told from two readings: the second
	// one comes soon after the start, not a whole interval later.
	second := time.After(firstUsageAfter)
	for {
		m.Check(ctx)
		for wait := true; wait; {
			select {
			case <-ctx.Done():
				return nil
			case <-read.C:
				wait = false
			case <-second:
				second, wait = nil, false
			case <-m.poke:
				if asked == nil {
					asked = time.After(max(m.settle, m.gap-time.Since(last)))
				}
			case <-asked:
				asked, last, wait = nil, time.Now(), false
			case <-retry.C:
				// A computer that woke is read at once: its note says so.
				wait = !m.beat()
				m.confirm()
				m.flush()
			}
		}
	}
}

// Check reads the computer once and reports what is due.
func (m *Monitor) Check(ctx context.Context) {
	s, err := m.opts.Collect(ctx)
	if err != nil {
		if ctx.Err() == nil {
			m.opts.Log.Error(err, "health check failed")
		}
		return
	}
	if len(s.Errors) > 0 {
		m.opts.Log.V(1).Info("some parts of the computer could not be read", "errors", strings.Join(s.Errors, "; "))
	}
	now := m.opts.Now()
	m.begin(now.Round(0), s)
	m.history.Record(now, s)
	m.mu.Lock()
	counts := m.counts
	m.counts = nil
	m.mu.Unlock()
	m.history.addCounts(now, counts)
	findings := Analyze(now, s, m.history, m.opts.Service)
	usage := usageOf(m.load, s.Load, now.Sub(m.loadAt))
	if s.Load != nil && (m.load == nil || usage.Over > 0) {
		m.load, m.loadAt = s.Load, now
	}
	parts, elsewhere := Components(s, usage, findings)
	findings = m.presence(now, s, parts, findings)
	m.publish(append(parts, m.status(now, findings, elsewhere)))

	current := map[string]bool{}
	m.pending = m.pending[:0]
	for _, f := range findings {
		current[f.Key()] = true
		if sent, ok := m.inflight[f.Key()]; ok && f.Level <= sent.finding.Level {
			continue
		}
		last, ok := m.history.Sent[f.Key()]
		if ok && f.Level <= last.Level && (f.Once || now.Sub(last.At) < repeatEvery) {
			continue
		}
		m.pending = append(m.pending, f)
	}
	// A finding that ended is forgotten, so its return is reported at once.
	// The repeat time is kept for one period, so one that flickers is not.
	for k, sent := range m.history.Sent {
		if !current[k] && now.Sub(sent.At) >= repeatEvery {
			delete(m.history.Sent, k)
		}
	}
	m.opts.Log.Info("health check", "findings", len(findings), "toSend", len(m.pending))
	m.flush()
}

// flush sends what is pending, keeps what was not taken and saves.
func (m *Monitor) flush() {
	var rest []Finding
	for _, f := range m.pending {
		var connection uint64
		if m.opts.Link != nil {
			connection, _ = m.opts.Link()
		}
		if m.opts.Send == nil || !m.opts.Send(f) {
			rest = append(rest, f)
			continue
		}
		m.opts.Log.Info("finding reported", "component", f.Component, "reason", f.Reason, "message", f.Message)
		if m.opts.Link == nil {
			m.delivered(f)
			continue
		}
		m.inflight[f.Key()] = inflight{finding: f, connection: connection}
	}
	m.pending = rest
	m.save()
}

// confirm is one retry tick: a finding whose connection is gone is pending
// again, one whose connection has lasted is delivered.
func (m *Monitor) confirm() {
	if len(m.inflight) == 0 {
		return
	}
	connection, up := m.opts.Link()
	for key, in := range m.inflight {
		switch {
		case !up || connection != in.connection:
			m.pending = append(m.pending, in.finding)
			delete(m.inflight, key)
		case in.ticks+1 >= confirmAfter:
			m.delivered(in.finding)
			delete(m.inflight, key)
		default:
			in.ticks++
			m.inflight[key] = in
		}
	}
	m.save()
}

// delivered records a finding as sent. Within the repeat period the worst
// level is remembered, so a value going back and forth is quiet.
func (m *Monitor) delivered(f Finding) {
	now, level := m.opts.Now(), f.Level
	if last, ok := m.history.Sent[f.Key()]; ok && now.Sub(last.At) < repeatEvery {
		level = max(level, last.Level)
	}
	m.history.Sent[f.Key()] = Sent{Level: level, At: now}
}

func (m *Monitor) save() {
	if err := m.history.Save(m.opts.HistoryPath); err != nil {
		m.opts.Log.Error(err, "save the health history")
	}
}

// componentCheck is the health check itself as an application: the proof that
// the computer is looked at, and the one that is not ready while a serious
// finding stands.
const componentCheck = "health-check"

// noteSerious is how many serious findings the note spells out.
const noteSerious = 3

// status is the result of one check. Its note has the time, so every check
// reaches the core, also one that found nothing. It is not ready only for a
// serious finding no part of the computer shows as its own (elsewhere).
func (m *Monitor) status(now time.Time, findings []Finding, elsewhere int) push.AppEvent {
	var serious []string
	for _, f := range findings {
		if f.Serious {
			serious = append(serious, f.Message)
		}
	}
	note := fmt.Sprintf("%schecked %s, findings: %d", m.opts.Mark, now.UTC().Format("2006-01-02 15:04 UTC"), len(findings))
	if n := len(serious); n > 0 {
		note += fmt.Sprintf(", serious: %d (%s", n, strings.Join(serious[:min(n, noteSerious)], "; "))
		if n > noteSerious {
			note += "; ..."
		}
		note += ")"
	}
	return push.AppEvent{Name: componentCheck, Kind: "Health", Ready: elsewhere == 0, Note: note}
}

// ComponentNetwork is the computer's network adapters as one part.
const ComponentNetwork = "network"

// Components lists the parts of the computer as applications, each with what
// it measures in its own words. A part with a serious finding is not ready
// and says the finding instead; a forecast does not take a part down.
// elsewhere counts the serious findings that belong to none of the parts,
// such as a crashing service.
func Components(s Snapshot, u *Usage, findings []Finding) (parts []push.AppEvent, elsewhere int) {
	parts = []push.AppEvent{
		{Name: ComponentSystem, Kind: "System", Ready: true},
		{Name: ComponentMemory, Kind: "Memory", Ready: true, Note: u.memoryNote()},
		{Name: ComponentCPU, Kind: "CPU", Ready: true, Note: u.cpuNote()},
		{Name: ComponentGPU, Kind: "GPU", Ready: true},
	}
	if s.Load != nil && s.Load.NetIn != nil {
		parts = append(parts, push.AppEvent{Name: ComponentNetwork, Kind: "Network", Ready: true, Note: u.networkNote()})
	}
	for _, d := range s.Disks {
		if removable(d) {
			continue
		}
		parts = append(parts, push.AppEvent{Name: diskName(d), Kind: "Disk",
			Ready: !strings.EqualFold(d.Health, "Unhealthy"), Note: diskNote(d)})
	}
	for _, v := range s.Volumes {
		parts = append(parts, push.AppEvent{Name: volumeName(v), Kind: "Volume", Ready: true, Note: volumeNote(v)})
	}
	if len(s.Batteries) > 0 {
		parts = append(parts, push.AppEvent{Name: ComponentBattery, Kind: "Battery", Ready: true, Note: batteryNote(s.Batteries)})
	}
	said := map[string]bool{}
	for _, f := range findings {
		if !f.Serious {
			continue
		}
		i := slices.IndexFunc(parts, func(p push.AppEvent) bool { return p.Name == f.Component })
		if i < 0 {
			elsewhere++
			continue
		}
		if p := &parts[i]; !said[p.Name] {
			p.Ready, p.Note, said[p.Name] = false, f.Message, true
		} else {
			p.Note += "; " + f.Message
		}
	}
	return parts, elsewhere
}

func diskNote(d Disk) string {
	var words []string
	if d.Health != "" {
		words = append(words, strings.ToLower(d.Health))
	}
	if d.Wear != nil {
		words = append(words, fmt.Sprintf("%.0f%% worn", *d.Wear))
	}
	if d.Temperature != nil {
		words = append(words, fmt.Sprintf("%.0f C", *d.Temperature))
	}
	return strings.Join(words, ", ")
}

func volumeNote(v Volume) string {
	p, ok := freePct(v)
	if !ok {
		return ""
	}
	return fmt.Sprintf("%.0f%% free (%s of %s)", p, bytesText(*v.Free), bytesText(*v.Size))
}

func batteryNote(bs []Battery) string {
	p, ok := batteryHealthPct(bs)
	if !ok {
		return ""
	}
	note := fmt.Sprintf("holds %.0f%% of its design capacity", p)
	return note + cycles(bs)
}

// publish replaces the component list and wakes Watch.
func (m *Monitor) publish(list []push.AppEvent) {
	m.mu.Lock()
	next := map[string]push.AppEvent{}
	for _, c := range list {
		next[c.Name] = c
	}
	// A component a reading missed is kept: a part that failed to answer
	// once has not left the computer.
	for name, c := range m.components {
		if _, ok := next[name]; !ok {
			next[name] = c
		}
	}
	m.components = next
	m.mu.Unlock()
	select {
	case m.changed <- struct{}{}:
	default:
	}
}

// Watch implements push.AppSource.
func (m *Monitor) Watch(ctx context.Context, emit func(push.AppEvent)) error {
	sent := map[string]push.AppEvent{}
	for {
		m.mu.Lock()
		list := make([]push.AppEvent, 0, len(m.components))
		for _, c := range m.components {
			list = append(list, c)
		}
		m.mu.Unlock()
		for _, c := range list {
			if prev, ok := sent[c.Name]; !ok || prev != c {
				sent[c.Name] = c
				emit(c)
			}
		}
		select {
		case m.emitted <- struct{}{}:
		default:
		}
		select {
		case <-ctx.Done():
			return nil
		case <-m.changed:
		}
	}
}
