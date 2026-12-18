// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"fmt"
	"strings"
)

// eventQuery asks one provider of one Windows event log for its fault
// events.
type eventQuery struct {
	channel, provider string
	ids               []int
}

var eventQueries = []eventQuery{
	{"System", "disk", []int{7, 11, 51, 153}},
	{"System", "Ntfs", []int{55}},
	{"System", "Microsoft-Windows-Ntfs", []int{55}},
	{"System", "stornvme", []int{129}},
	{"System", "storahci", []int{129}},
	{"System", "Microsoft-Windows-WHEA-Logger", []int{17, 18, 19, 47}},
	{"System", "Microsoft-Windows-Kernel-Power", []int{41}},
	{"System", "Microsoft-Windows-WER-SystemErrorReporting", []int{1001}},
	{"System", "Display", []int{4101}},
	{"System", "Service Control Manager", []int{7031, 7034}},
	// Not a fault: when Windows was told to shut down or restart, so that
	// what stops while it does is not counted as a crash.
	{"System", "User32", []int{1074}},
	{"System", "Microsoft-Windows-WindowsUpdateClient", []int{20}},
	{"System", "Microsoft-Windows-Resource-Exhaustion-Detector", []int{2004}},
	{"Application", "Application Error", []int{1000}},
	{"Application", "Application Hang", []int{1002}},
}

// xpath selects the provider's events of the last seven days.
func (q eventQuery) xpath() string {
	ids := make([]string, len(q.ids))
	for i, id := range q.ids {
		ids[i] = fmt.Sprintf("EventID=%d", id)
	}
	return fmt.Sprintf("*[System[Provider[@Name='%s'] and (%s) and TimeCreated[timediff(@SystemTime) <= %d]]]",
		q.provider, strings.Join(ids, " or "), eventWindow.Milliseconds())
}
