// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

// Package winlive follows a Windows computer as things happen, with nothing
// polled: the event log pushes its entries, and Event Tracing for Windows
// (ETW) pushes the requests of the system's web server
// (docs/adr/0024-host-health-windows-macos.md). The mapping and counting are
// plain Go; the system calls are in the windows files.
package winlive

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/triageagent-dev/agent/hosthealth"
)

// systemService takes the computer's own faults.
const systemService = "system"

// Reasons of the warnings sent for an application.
const (
	reasonError          = "ErrorLogged"
	reasonProgramCrashed = "ProgramCrashed"
	reasonProgramHung    = "ProgramNotResponding"
	reasonServiceFailed  = "ServiceFailed"
	reasonRequestFailed  = "RequestFailed"
)

// Names tells which application an entry belongs to. A nil member knows
// nothing.
type Names struct {
	// Display is the application of the service with this display name.
	Display func(display string) (string, bool)
	// Process is the application of a running process.
	Process func(pid uint32) (string, bool)
	// Source is the application that claims a provider or a log, by its
	// triageagent.dev/logs mark.
	Source func(name string) (string, bool)
	// People matches the account names to mask.
	People *regexp.Regexp
}

// Line is one event as the log collector counts it.
type Line struct {
	Service string
	// Priority is syslog's: 3 an error, 4 a warning.
	Priority int
	Message  string
	// Reason and Key are the warning's type and what makes two events the
	// same one.
	Reason, Key string
}

// LineOf maps an event to the watched application it belongs to: what the
// Service Control Manager or a crash names, the application that claims the
// event's provider or log, the one of the provider's own name, or the one
// whose process wrote it. An event of nothing watched is kept, under the
// system, only when it is a fault of the computer; else ok is false. The
// message is the event's provider, id and first data values, without paths
// and account names.
func LineOf(e hosthealth.Event, names Names, watched []string) (line Line, ok bool) {
	l := Line{Priority: 3, Reason: reasonError}
	if e.Level == 3 {
		l.Priority = 4
	}
	provider := strings.ToLower(e.Provider)
	first := ""
	if len(e.Data) > 0 {
		first = e.Data[0]
	}
	take := func(name string, found bool) {
		if l.Service == "" && found && slices.Contains(watched, name) {
			l.Service = name
		}
	}
	// about is an entry one program writes for another: the writer's own
	// process and name say nothing.
	about := true
	switch provider {
	case "service control manager":
		l.Reason = reasonServiceFailed
		if names.Display != nil {
			take(names.Display(first))
		}
	case "application error":
		l.Reason = reasonProgramCrashed
		take(appName(first), true)
	case "application hang":
		l.Reason = reasonProgramHung
		take(appName(first), true)
	default:
		about = false
		if names.Source != nil {
			take(names.Source(provider))
			take(names.Source(strings.ToLower(e.Channel)))
		}
		take(appName(provider), true)
		if names.Process != nil && e.PID != 0 && l.Service == "" {
			take(names.Process(e.PID))
		}
	}
	if l.Service == "" {
		// Another program's crash is its owner's matter, not the
		// computer's; the health findings report repeated ones.
		if about || !hosthealth.IsFault(e) {
			return Line{}, false
		}
		l.Service = systemService
	}
	var data []string
	for _, d := range e.Data {
		if d = clean(d, names.People); d != "" {
			data = append(data, d)
		}
	}
	l.Message = fmt.Sprintf("%s event %d: %s", e.Provider, e.ID, strings.Join(data, " | "))
	l.Key = fmt.Sprintf("%s/%d", provider, e.ID)
	return l, true
}
