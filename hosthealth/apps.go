// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// What an application did in a day, kept in the history beside the hardware's
// numbers. The counts stay on the computer; a finding leaves it when a day is
// far from the application's usual one.
const (
	AppErrors         = "errors"
	AppFailedRequests = "failedRequests"

	appPrefix = "app/"
	// A day is unusual from appFloor of them on, and appTimes the usual day.
	appFloor = 10
	appTimes = 3
	// appUsualDays is how many days back the usual day is taken from.
	appUsualDays = 14
)

var appWhat = map[string]struct{ reason, what string }{
	AppErrors:         {"AppErrorsRising", "logged %.0f errors today"},
	AppFailedRequests: {"AppRequestsFailing", "answered %.0f requests with a server error today"},
}

func appSeries(app, what string) string { return appPrefix + app + "." + what }

// addCounts adds what was counted since the last reading to now's day.
func (h *History) addCounts(now time.Time, counts map[string]float64) {
	if len(counts) == 0 {
		return
	}
	day := now.UTC().Format(dayLayout)
	if h.Days[day] == nil {
		h.Days[day] = map[string]float64{}
	}
	for series, n := range counts {
		h.Days[day][series] += n
	}
}

// usual is the middle value of series over the days before now's that the
// computer was read on; a day without the series is a day with none.
func (h *History) usual(series string, now time.Time) float64 {
	today := now.UTC().Format(dayLayout)
	oldest := now.UTC().AddDate(0, 0, -appUsualDays).Format(dayLayout)
	var values []float64
	for d, v := range h.Days {
		if d < today && d >= oldest {
			values = append(values, v[series])
		}
	}
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	return values[len(values)/2]
}

// analyzeApps reports the applications whose day is unusual. The level steps
// with each doubling, so a storm is a few reports, not one an error.
func analyzeApps(now time.Time, h *History, add addFunc) {
	for series, n := range h.Days[now.UTC().Format(dayLayout)] {
		rest, ok := strings.CutPrefix(series, appPrefix)
		dot := strings.LastIndexByte(rest, '.')
		if !ok || dot < 0 {
			continue
		}
		app, w := rest[:dot], appWhat[rest[dot+1:]]
		usual := h.usual(series, now)
		if w.reason == "" || n < appFloor || n < appTimes*usual {
			continue
		}
		add(app, "Application", w.reason, "", countLevel(int(n)), "%s %s; a usual day has %.0f",
			app, fmt.Sprintf(w.what, n), usual)
	}
}
