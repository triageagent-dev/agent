// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"context"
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
	Log     logr.Logger
	Now     func() time.Time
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

	mu         sync.Mutex
	components map[string]push.AppEvent
	changed    chan struct{}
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
		inflight: map[string]inflight{}, changed: make(chan struct{}, 1)}
}

// Run reads the computer now and every interval until ctx ends.
func (m *Monitor) Run(ctx context.Context) error {
	read := time.NewTicker(m.opts.Interval)
	defer read.Stop()
	retry := time.NewTicker(retryEvery)
	defer retry.Stop()
	for {
		m.Check(ctx)
		for wait := true; wait; {
			select {
			case <-ctx.Done():
				return nil
			case <-read.C:
				wait = false
			case <-retry.C:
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
	m.history.Record(now, s)
	m.publish(Components(s))
	findings := Analyze(now, s, m.history, m.opts.Service)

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

// Components lists the hardware of a reading as applications. A component is
// not ready only when Windows says it is failing now: a forecast does not
// take an application down.
func Components(s Snapshot) []push.AppEvent {
	out := []push.AppEvent{
		{Name: ComponentSystem, Kind: "System", Ready: true},
		{Name: ComponentMemory, Kind: "Memory", Ready: true},
		{Name: ComponentCPU, Kind: "CPU", Ready: true},
		{Name: ComponentGPU, Kind: "GPU", Ready: true},
	}
	for _, d := range s.Disks {
		if removable(d) {
			continue
		}
		out = append(out, push.AppEvent{Name: diskName(d), Kind: "Disk",
			Ready: !strings.EqualFold(d.Health, "Unhealthy")})
	}
	for _, v := range s.Volumes {
		out = append(out, push.AppEvent{Name: volumeName(v), Kind: "Volume", Ready: true})
	}
	if len(s.Batteries) > 0 {
		out = append(out, push.AppEvent{Name: ComponentBattery, Kind: "Battery", Ready: true})
	}
	return out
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
		case <-ctx.Done():
			return nil
		case <-m.changed:
		}
	}
}
