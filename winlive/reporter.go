// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package winlive

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/triageagent-dev/agent/hosthealth"
)

const (
	// The first of a kind is sent at once; its repeats wait this long and
	// are sent as one with their number, twice as long each time.
	repeatMin = 5 * time.Minute
	repeatMax = time.Hour
	// All warnings together: a burst, then one per reportRefill.
	reportBurst  = 20
	reportRefill = time.Minute
	// reportRetry is how often what could not be sent is tried again.
	reportRetry = 10 * time.Second
	// maxKinds bounds the kinds remembered; more are one kind per app.
	maxKinds = 500
)

// Warning is one error of a watched application.
type Warning struct {
	App, Reason, Message string
	// Key tells the kinds of error of one application apart.
	Key string
}

// Countable says what a warning is counted as when only what matters for a
// prognosis is sent. A crash or a failed service is told at once all the same.
func (w Warning) Countable() (what string, ok bool) {
	switch w.Reason {
	case reasonError:
		return hosthealth.AppErrors, true
	case reasonRequestFailed:
		return hosthealth.AppFailedRequests, true
	}
	return "", false
}

type kindKey struct{ app, reason, key string }

type kind struct {
	warning Warning
	waiting int // not sent yet
	order   uint64
	next    time.Time
	gap     time.Duration
}

// Reporter sends each watched application's errors as they happen. The
// collectors report a minute's counts, and only past a threshold made for a
// cluster; one error on a person's computer is worth telling.
type Reporter struct {
	send func(Warning) bool
	now  func() time.Time
	wake chan struct{}

	mu     sync.Mutex
	kinds  map[kindKey]*kind
	order  uint64
	tokens float64
	filled time.Time
}

// NewReporter returns a Reporter that sends with send, which says whether the
// warning was taken.
func NewReporter(send func(Warning) bool) *Reporter {
	return &Reporter{send: send, now: time.Now, wake: make(chan struct{}, 1),
		kinds: map[kindKey]*kind{}, tokens: reportBurst}
}

// Add takes one error. It does not block: Run sends.
func (r *Reporter) Add(w Warning) {
	r.mu.Lock()
	key := kindKey{w.App, w.Reason, w.Key}
	k := r.kinds[key]
	if k == nil && len(r.kinds) >= maxKinds {
		key = kindKey{app: w.App, key: "other"}
		k = r.kinds[key]
	}
	if k == nil {
		k = &kind{}
		r.kinds[key] = k
	}
	if k.waiting == 0 {
		r.order++
		k.order = r.order
	}
	k.warning = w
	k.waiting++
	r.mu.Unlock()
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run sends until ctx ends. It sleeps while there is nothing to send.
func (r *Reporter) Run(ctx context.Context) error {
	for {
		var again <-chan time.Time
		if wait, pending := r.flush(); pending {
			again = time.After(wait)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-r.wake:
		case <-again:
		}
	}
}

// flush sends what is due, oldest first. It reports how long until more may
// be, and whether anything waits.
func (r *Reporter) flush() (wait time.Duration, pending bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	if !r.filled.IsZero() {
		r.tokens = min(reportBurst, r.tokens+max(0, now.Sub(r.filled).Seconds())/reportRefill.Seconds())
	}
	r.filled = now

	var due []*kind
	wait = repeatMax
	for key, k := range r.kinds {
		switch {
		case k.waiting == 0:
			// Quiet for a whole period: the next one is news again.
			if now.After(k.next.Add(k.gap)) {
				delete(r.kinds, key)
			}
		case now.Before(k.next):
			wait, pending = min(wait, k.next.Sub(now)), true
		default:
			due = append(due, k)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i].order < due[j].order })
	for _, k := range due {
		w := k.warning
		if k.waiting > 1 {
			w.Message = fmt.Sprintf("%s (%d times)", w.Message, k.waiting)
		}
		if r.tokens < 1 || !r.send(w) {
			return min(wait, reportRetry), true
		}
		r.tokens--
		k.waiting = 0
		k.gap = min(max(2*k.gap, repeatMin), repeatMax)
		k.next = now.Add(k.gap)
	}
	return wait, pending
}

// RequestWarning is the warning for a web request that ended in a server
// error.
func RequestWarning(app, method, route string, status int) Warning {
	if method == "" {
		method = "request"
	}
	m := fmt.Sprintf("%s %s answered %d", method, route, status)
	return Warning{App: app, Reason: reasonRequestFailed, Message: m, Key: m}
}

// While runs run as long as wanted says so, looking again every interval, and
// starts it again that long after it returns by itself. It ends with ctx.
func While(ctx context.Context, every time.Duration, wanted func() bool, run func(context.Context)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if wanted() {
			runWhile(ctx, t.C, wanted, run)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// runWhile is one run: it returns when run did, after ending it once it is no
// longer wanted.
func runWhile(ctx context.Context, look <-chan time.Time, wanted func() bool, run func(context.Context)) {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan struct{})
	go func() { defer close(done); run(ctx) }()
	for {
		select {
		case <-done:
			return
		case <-look:
			if !wanted() {
				stop()
				<-done
				return
			}
		}
	}
}
