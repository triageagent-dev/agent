// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package fleet

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/triageagent-dev/agent/push"
)

const (
	// DefaultInterval is how often a computer reports when nothing changed.
	DefaultInterval = 5 * time.Minute
	// DefaultRetention is how long a computer that does not report is kept:
	// the core's retention of silent computers.
	DefaultRetention = 24 * 24 * time.Hour
	// silentAfter is how many intervals without a report make a computer
	// silent.
	silentAfter = 3

	// PartLink is the part the table adds to every computer: whether it
	// reports. Its kind is LinkKind.
	PartLink = "check-in"
	LinkKind = "Link"

	domainComputer = "computer"
	stamp          = "2006-01-02 15:04 UTC"
)

// TableOptions configures a Table.
type TableOptions struct {
	// Interval is how often the computers report; Retention how long one
	// that does not is kept.
	Interval, Retention time.Duration
	// StatePath is the file the computers are kept in over a restart; empty
	// keeps none.
	StatePath string
	Now       func() time.Time
}

// Table is the computers a receiver has heard from. A receiver holds what it
// is sent for minutes; a laptop is shut for a night or a holiday, and stays a
// computer of its workspace all the while, with the last it said.
type Table struct {
	opts TableOptions

	mu        sync.Mutex
	computers map[string]*Report // by namespace
	// learned is when this table took each computer's present report, for
	// Since: what to tell the other replicas.
	learned map[string]time.Time
	unsaved bool
}

// NewTable returns a table with the computers of its state file.
func NewTable(o TableOptions) (*Table, error) {
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.Retention <= 0 {
		o.Retention = DefaultRetention
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	t := &Table{opts: o, computers: map[string]*Report{}, learned: map[string]time.Time{}}
	if o.StatePath != "" {
		b, err := os.ReadFile(o.StatePath)
		switch {
		case errors.Is(err, os.ErrNotExist):
		case err != nil:
			return nil, fmt.Errorf("computers state: %w", err)
		default:
			if err := json.Unmarshal(b, &t.computers); err != nil {
				return nil, fmt.Errorf("computers state %s: %w", o.StatePath, err)
			}
		}
	}
	return t, nil
}

// Len is how many computers the table holds.
func (t *Table) Len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.computers)
}

// Observe takes the computers a receiver holds now, by namespace.
func (t *Table) Observe(reports map[string]Report) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for ns, r := range reports {
		if old := t.computers[ns]; old == nil || r.At.After(old.At) {
			t.computers[ns] = &r
			t.learned[ns] = t.opts.Now()
			t.unsaved = true
		}
	}
}

// Since is the computers whose report this table took after since, by
// namespace: what a replica tells the others. The zero time gives them all.
func (t *Table) Since(since time.Time) map[string]Report {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := map[string]Report{}
	for ns, c := range t.computers {
		if since.IsZero() || t.learned[ns].After(since) {
			out[ns] = *c
		}
	}
	return out
}

// Parts is every part of every computer as a workload of the application
// that is the computer, and forgets the computers silent for the retention.
func (t *Table) Parts() []push.AppEvent {
	now := t.opts.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []push.AppEvent
	for ns, c := range t.computers {
		quiet := now.Sub(c.At)
		if quiet >= t.opts.Retention {
			delete(t.computers, ns)
			delete(t.learned, ns)
			t.unsaved = true
			continue
		}
		link := Part{Name: PartLink, Kind: LinkKind, Ready: true, Note: "reports every " + t.opts.Interval.String()}
		if quiet >= silentAfter*t.opts.Interval {
			link.Note = "no word since " + c.At.UTC().Format(stamp)
		}
		for _, p := range append(c.Parts[:len(c.Parts):len(c.Parts)], link) {
			out = append(out, push.AppEvent{Name: p.Name, Kind: p.Kind, Ready: p.Ready, Note: p.Note,
				Namespace: ns, Group: c.Host, Domain: domainComputer, Description: c.Description, Version: c.Build})
		}
	}
	return out
}

// Save writes the table to its state file when it changed.
func (t *Table) Save() error {
	if t.opts.StatePath == "" {
		return nil
	}
	t.mu.Lock()
	if !t.unsaved {
		t.mu.Unlock()
		return nil
	}
	t.unsaved = false
	b, err := json.Marshal(t.computers)
	t.mu.Unlock()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(t.opts.StatePath), 0o700); err != nil {
		return err
	}
	tmp := t.opts.StatePath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, t.opts.StatePath)
}
