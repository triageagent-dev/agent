// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	// historyDays is how long a daily value is kept.
	historyDays = 180
	// trendDays is the span a forecast is fitted over.
	trendDays = 90
	// trendMinDays is how many days with a value, and how many days from the
	// first to the last, a forecast needs.
	trendMinDays = 7
	// trendMinFit is the least R squared of the fitted line: below it the
	// values wander and say nothing about a date.
	trendMinFit = 0.6
	dayLayout   = "2006-01-02"
)

// History is what the agent remembers between runs: one value per series per
// day, and when each finding was last sent.
type History struct {
	Days map[string]map[string]float64 `json:"days"`
	Sent map[string]Sent               `json:"sent"`
	// Presence is when the spot last ran and why it was last away.
	Presence Presence `json:"presence"`
}

// Sent is the last report of one finding: the worst level reported and when.
type Sent struct {
	Level int       `json:"level"`
	At    time.Time `json:"at"`
}

// NewHistory returns an empty history.
func NewHistory() *History {
	return &History{Days: map[string]map[string]float64{}, Sent: map[string]Sent{}}
}

// LoadHistory reads path. A missing file is an empty history; a damaged one
// is an error with an empty history, so the agent can go on.
func LoadHistory(path string) (*History, error) {
	h := NewHistory()
	if path == "" {
		return h, nil
	}
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return h, nil
	}
	if err != nil {
		return h, err
	}
	if err := json.Unmarshal(b, h); err != nil {
		return NewHistory(), fmt.Errorf("history %s: %w", path, err)
	}
	if h.Days == nil {
		h.Days = map[string]map[string]float64{}
	}
	if h.Sent == nil {
		h.Sent = map[string]Sent{}
	}
	return h, nil
}

// Save writes the history through a temporary file, so a power cut leaves
// the old one.
func (h *History) Save(path string) error {
	if path == "" {
		return nil
	}
	b, err := json.Marshal(h)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Record stores the reading's numbers under now's day. A later reading of
// the same day replaces them, except a temperature, which keeps the day's
// highest.
func (h *History) Record(now time.Time, s Snapshot) {
	day := now.UTC().Format(dayLayout)
	v := h.Days[day]
	if v == nil {
		v = map[string]float64{}
		h.Days[day] = v
	}
	set := func(k string, p *float64) {
		if p != nil {
			v[k] = *p
		}
	}
	for _, d := range s.Disks {
		if removable(d) {
			continue
		}
		c := diskName(d)
		set(c+".wear", d.Wear)
		set(c+".readErrors", d.ReadErrors)
		set(c+".writeErrors", d.WriteErrors)
		if t := d.Temperature; t != nil && *t > v[c+".temperatureMax"] {
			v[c+".temperatureMax"] = *t
		}
	}
	for _, vol := range s.Volumes {
		if p, ok := freePct(vol); ok {
			v[volumeName(vol)+".freePct"] = p
		}
	}
	if p, ok := batteryHealthPct(s.Batteries); ok {
		v["battery.healthPct"] = p
	}
	oldest := now.UTC().AddDate(0, 0, -historyDays).Format(dayLayout)
	for d := range h.Days {
		if d < oldest {
			delete(h.Days, d)
		}
	}
}

// Before returns the newest value of series recorded before now's day.
func (h *History) Before(series string, now time.Time) (float64, bool) {
	today := now.UTC().Format(dayLayout)
	best, val, ok := "", 0.0, false
	for d, v := range h.Days {
		if x, has := v[series]; has && d < today && d > best {
			best, val, ok = d, x, true
		}
	}
	return val, ok
}

// Trend fits a line to series over the last trendDays and returns its change
// per day. ok is false with too few days or a poor fit.
func (h *History) Trend(series string, now time.Time) (perDay float64, ok bool) {
	oldest := now.UTC().AddDate(0, 0, -trendDays).Format(dayLayout)
	var days []string
	for d, v := range h.Days {
		if _, has := v[series]; has && d >= oldest {
			days = append(days, d)
		}
	}
	if len(days) < trendMinDays {
		return 0, false
	}
	sort.Strings(days)
	first, err := time.Parse(dayLayout, days[0])
	if err != nil {
		return 0, false
	}
	var n, sx, sy, sxx, sxy, syy float64
	var last float64
	for _, d := range days {
		t, err := time.Parse(dayLayout, strings.TrimSpace(d))
		if err != nil {
			continue
		}
		x, y := t.Sub(first).Hours()/24, h.Days[d][series]
		n, sx, sy, sxx, sxy, syy, last = n+1, sx+x, sy+y, sxx+x*x, sxy+x*y, syy+y*y, x
	}
	if last < trendMinDays-1 {
		return 0, false
	}
	den := n*sxx - sx*sx
	spread := n*syy - sy*sy
	if den == 0 || spread <= 0 {
		return 0, false
	}
	cov := n*sxy - sx*sy
	if cov*cov/(den*spread) < trendMinFit {
		return 0, false
	}
	return cov / den, true
}
