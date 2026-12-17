// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"strings"

	"github.com/triageagent-dev/agent/push"
)

// computerDomain is the category a computer is listed under.
const computerDomain = "computer"

// computer is what a computer is, as its spot tells it. No serial number and
// no name of a person.
type computer struct {
	// model is the maker's name for it; system its operating system; version
	// that system's build; memory and cpu what is in it. Empty is not known.
	model, system, version, memory, cpu string
}

func (c computer) String() string {
	var parts []string
	for _, p := range []string{c.model, c.cpu, c.memory, c.system} {
		if p = strings.TrimSpace(p); p != "" {
			parts = append(parts, p)
		}
	}
	return strings.Join(parts, " · ")
}

// computerSource makes every application of src a component of one: the
// computer. A workspace of 500 computers then lists 500 things, not 500 of
// each disk, drive and service.
type computerSource struct {
	src  push.AppSource
	name string
	what computer
}

// Watch implements push.AppSource.
func (s computerSource) Watch(ctx context.Context, emit func(push.AppEvent)) error {
	description := s.what.String()
	return s.src.Watch(ctx, func(e push.AppEvent) {
		e.Group, e.Domain, e.Description, e.Version = s.name, computerDomain, description, s.what.version
		emit(e)
	})
}

// hostEvent is a warning as the telemetry wants it: about the application, or
// about the computer with the application named in the text.
func (o hostOptions) hostEvent(e push.HostEvent) push.HostEvent {
	if o.critical() {
		if !strings.HasPrefix(e.Message, e.Name) {
			e.Message = e.Name + ": " + e.Message
		}
		e.Name = o.cluster
	}
	return e
}
