// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/triageagent-dev/agent/push"
)

// A computer goes quiet for ordinary reasons: it is shut down, or its lid is
// closed. The core cannot tell those from a spot that stopped or cannot
// connect, so the spot says how it leaves, and on its return why it was away.
// What it needs for that stays on the computer, in the history file.

// Why a computer was not heard from.
const (
	// WhyShutDown is an orderly shutdown or restart.
	WhyShutDown = "shutdown"
	// WhyAsleep is the spot standing still while it ran: sleep or hibernation.
	WhyAsleep = "asleep"
	// WhyPowerLost is the computer going off without shutting down.
	WhyPowerLost = "powerLost"
	// WhySpotStopped is the spot being stopped while the computer stayed on.
	WhySpotStopped = "spotStopped"
	// WhySpotDied is the spot not running while the computer stayed on,
	// with nobody having stopped it.
	WhySpotDied = "spotDied"
	// WhyNoLink is the spot running without reaching the core.
	WhyNoLink = "noLink"
)

// How the spot left, as Goodbye is told.
const (
	// LeftShutdown is the system shutting down, LeftStopped the spot alone
	// being stopped, LeftUnknown a stop the system does not explain.
	LeftShutdown = "shutdown"
	LeftStopped  = "stopped"
	LeftUnknown  = "unknown"
)

const (
	// awayMin is the shortest absence told: an update or a restart of the
	// spot is shorter.
	awayMin = 5 * time.Minute
	// pausedAfter is the gap between two beats that only a computer standing
	// still explains; a beat comes every retryEvery.
	pausedAfter = 3 * time.Minute
	// noLinkAfter is how long the spot runs without the core before it is
	// told.
	noLinkAfter = 5 * time.Minute
	// awayReported is how long after its return an absence that needs a
	// person's eye stays a finding.
	awayReported = 24 * time.Hour
	// bootSlack is how far two readings of the start time may differ.
	bootSlack = 2 * time.Minute

	stamp = "2006-01-02 15:04 UTC"
)

// Presence is when the spot last ran and the last time it was away.
type Presence struct {
	Seen *time.Time `json:"seen,omitempty"`
	Away *Absence   `json:"away,omitempty"`
}

// Absence is one time the computer was not heard from.
type Absence struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
	Why  string    `json:"why"`
}

var whyText = map[string]string{
	WhyShutDown:    "the computer was shut down",
	WhyAsleep:      "the computer was asleep",
	WhyPowerLost:   "the computer went off without shutting down",
	WhySpotStopped: "the spot was stopped while the computer stayed on",
	WhySpotDied:    "the spot was not running while the computer stayed on, and nobody stopped it",
	WhyNoLink:      "the spot ran but could not reach the core",
}

// The absences a person should hear of, and the reason each is reported with.
var whyReason = map[string]string{
	WhyPowerLost: "ComputerLostPower",
	WhySpotDied:  "SpotWasNotRunning",
	WhyNoLink:    "SpotCouldNotConnect",
}

func (a Absence) String() string {
	return fmt.Sprintf("%s from %s to %s", whyText[a.Why], a.From.UTC().Format(stamp), a.To.UTC().Format(stamp))
}

// left is the mark Goodbye leaves beside the history: how the spot stopped.
type left struct {
	How string    `json:"how"`
	At  time.Time `json:"at"`
}

func leftPath(history string) string {
	if history == "" {
		return ""
	}
	return history + ".left"
}

// readLeft returns how the spot stopped the last time; "" when it did not
// say.
func readLeft(history string) string {
	b, err := os.ReadFile(leftPath(history))
	if err != nil {
		return ""
	}
	var l left
	if json.Unmarshal(b, &l) != nil {
		return ""
	}
	return l.How
}

// returned says why the spot was not running from seen to now; nil when it
// was not away long enough to tell. boot is when the system started, zero
// when not known.
func returned(seen time.Time, how string, now, boot time.Time, events []Event) *Absence {
	if seen.IsZero() || now.Sub(seen) < awayMin {
		return nil
	}
	a := &Absence{From: seen, To: now}
	restarted := !boot.IsZero() && boot.After(seen)
	switch {
	case how == LeftShutdown, shutDownBetween(events, seen, now), restarted && how != "":
		a.Why = WhyShutDown
	case restarted:
		a.Why = WhyPowerLost
	case how != "":
		a.Why = WhySpotStopped
	default:
		a.Why = WhySpotDied
	}
	return a
}

// shutDownBetween reports whether the system's log has a shutdown in the
// time. Windows that starts fast does not stop its services to shut down, so
// the spot is not told; the log is.
func shutDownBetween(events []Event, from, to time.Time) bool {
	for _, e := range events {
		if kindOf(e) == KindShutdown && e.Time.After(from.Add(-pausedAfter)) && !e.Time.After(to) {
			return true
		}
	}
	return false
}

// begin places the spot's start: why it was away, read once, at the first
// reading.
func (m *Monitor) begin(now time.Time, s Snapshot) {
	if m.began {
		return
	}
	m.began = true
	p := &m.history.Presence
	if p.Seen != nil {
		if a := returned(*p.Seen, readLeft(m.opts.HistoryPath), now, bootOf(s), s.Events); a != nil {
			p.Away = a
			m.opts.Log.Info("back", "away", a.String())
		}
	}
	if path := leftPath(m.opts.HistoryPath); path != "" {
		_ = os.Remove(path)
	}
	m.beatAt = now
	p.Seen = &now
}

// beat marks the spot as running now, and reports whether it found an
// absence: a computer that stood still, or a core it could not reach.
func (m *Monitor) beat() (found bool) {
	if !m.began {
		return false
	}
	now := m.opts.Now().Round(0) // the wall clock: the other stops in sleep
	p := &m.history.Presence
	up := true
	if m.opts.Link != nil {
		_, up = m.opts.Link()
	}
	switch {
	case now.Sub(m.beatAt) >= pausedAfter:
		p.Away, found = &Absence{From: m.beatAt, To: now, Why: WhyAsleep}, true
		m.downSince = time.Time{} // no core in sleep is no news
	case !up:
		if m.downSince.IsZero() {
			m.downSince = now
		}
	case !m.downSince.IsZero():
		if now.Sub(m.downSince) >= noLinkAfter {
			p.Away, found = &Absence{From: m.downSince, To: now, Why: WhyNoLink}, true
		}
		m.downSince = time.Time{}
	}
	m.beatAt, p.Seen = now, &now
	return found
}

// presence completes what the reading says about the computer's comings and
// goings: the system part's note, and a finding for an absence a person
// should hear of.
func (m *Monitor) presence(now time.Time, s Snapshot, parts []push.AppEvent, findings []Finding) []Finding {
	if b := bootOf(s); !b.IsZero() && (m.boot.IsZero() || b.Sub(m.boot).Abs() > bootSlack) {
		m.boot = b
	}
	a := m.history.Presence.Away
	if a != nil && a.Why == WhyAsleep && shutDownBetween(s.Events, a.From, a.To) {
		a.Why = WhyShutDown
	}
	var words []string
	if !m.boot.IsZero() {
		words = append(words, "up since "+m.boot.UTC().Format(stamp))
	}
	if a != nil {
		words = append(words, "before that "+a.String())
	}
	for i := range parts {
		if parts[i].Name == ComponentSystem && parts[i].Ready {
			parts[i].Note = strings.Join(words, "; ")
		}
	}
	if a == nil || whyReason[a.Why] == "" || now.Sub(a.To) >= awayReported {
		return findings
	}
	return append(findings, Finding{Component: ComponentSystem, Kind: "System", Reason: whyReason[a.Why],
		Subject: strconv.FormatInt(a.To.Unix(), 10), Level: 1, Once: true, Message: a.String()})
}

func bootOf(s Snapshot) time.Time {
	if s.Boot == nil {
		return time.Time{}
	}
	return *s.Boot
}

// goodbyeWait is how long Goodbye waits for the note to leave the monitor.
const goodbyeWait = time.Second

// Goodbye tells that the spot stops now and how: one of the Left values. It
// leaves a mark for the next start and puts the words on the system part, so
// a computer that is shut down is not read as one that lost contact. It
// returns when the note was handed to the transport, or after a moment.
func (m *Monitor) Goodbye(how string) {
	now := m.opts.Now().UTC()
	if path := leftPath(m.opts.HistoryPath); path != "" {
		if b, err := json.Marshal(left{How: how, At: now}); err == nil {
			if err := os.WriteFile(path, b, 0o600); err != nil {
				m.opts.Log.Error(err, "the stop is not recorded")
			}
		}
	}
	note := "the spot stopped at " + now.Format(stamp) + ": it was stopped, or the computer shut down"
	switch how {
	case LeftShutdown:
		note = "shut down at " + now.Format(stamp)
	case LeftStopped:
		note = "the spot was stopped at " + now.Format(stamp) + " while the computer stayed on"
	}
	m.mu.Lock()
	system, ok := m.components[ComponentSystem]
	m.mu.Unlock()
	if !ok {
		return // nothing was read yet: there is no part to say it on
	}
	if system.Ready || system.Note == "" {
		system.Note = note
	} else {
		system.Note = note + "; " + system.Note
	}
	select {
	case <-m.emitted:
	default:
	}
	m.publish([]push.AppEvent{system})
	select {
	case <-m.emitted:
	case <-time.After(goodbyeWait):
	}
}
