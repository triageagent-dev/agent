// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

// Package hosthealth reads the hardware health and the fault events of a
// Windows computer, keeps a daily history of the readings on the computer,
// and reports findings: what is failing now and what a trend says will fail
// (docs/adr/0024-host-health-windows-macos.md). Only the findings leave the machine.
//
// The reading is each system's own calls, with no program started to make
// it; what turns their bytes into values has no build tags, so it is tested
// on any machine.
package hosthealth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// Snapshot is one reading of the computer.
type Snapshot struct {
	Disks     []Disk    `json:"disks"`
	Volumes   []Volume  `json:"volumes"`
	Batteries []Battery `json:"batteries"`
	Thermal   []Thermal `json:"thermal"`
	// Events are the fault events of the last seven days.
	Events []Event `json:"events"`
	// Boot is when the system started; nil when it was not read.
	Boot *time.Time `json:"boot,omitempty"`
	// Load is how busy the computer is; nil when it was not read.
	Load *Load `json:"load,omitempty"`
	// Errors names the parts that could not be read. A part that fails does
	// not fail the reading: many computers lack a temperature sensor or a
	// battery.
	Errors []string `json:"errors"`
}

// Disk is one physical disk. A nil number is one the disk does not report.
type Disk struct {
	ID           string   `json:"id"`
	Model        string   `json:"model"`
	Media        string   `json:"media"`
	Bus          string   `json:"bus"`
	Health       string   `json:"health"`
	Wear         *float64 `json:"wear"`
	Temperature  *float64 `json:"temperature"`
	ReadErrors   *float64 `json:"readErrors"`
	WriteErrors  *float64 `json:"writeErrors"`
	PowerOnHours *float64 `json:"powerOnHours"`
}

// Volume is one fixed drive letter.
type Volume struct {
	ID   string   `json:"id"`
	Size *float64 `json:"size"`
	Free *float64 `json:"free"`
}

// Battery holds capacities in mWh.
type Battery struct {
	DesignCapacity *float64 `json:"designCapacity"`
	FullCapacity   *float64 `json:"fullCapacity"`
	CycleCount     *float64 `json:"cycleCount"`
}

// Thermal is one ACPI thermal zone.
type Thermal struct {
	Zone    string  `json:"zone"`
	Celsius float64 `json:"celsius"`
}

// Event is one fault event. Linux and macOS say what it is in Kind; a
// Windows event carries its provider and id, and Kind follows from them. A
// Windows event's rendered message is never read: it is localised and can
// name a user.
type Event struct {
	Kind     string `json:"kind,omitempty"`
	Provider string `json:"provider,omitempty"`
	ID       int    `json:"id,omitempty"`
	// Level is the Windows level: 1 critical, 2 error, 3 warning.
	Level int `json:"level,omitempty"`
	// Channel is the Windows log, PID the process that wrote the event.
	Channel string    `json:"channel,omitempty"`
	PID     uint32    `json:"pid,omitempty"`
	Time    time.Time `json:"time"`
	Data    []string  `json:"data"`
}

// Collector returns one reading.
type Collector func(ctx context.Context) (Snapshot, error)

// File reads a saved reading, to try the findings on a computer that has
// nothing wrong with it. An event without a time counts as happening now.
func File(path string) Collector {
	return func(context.Context) (Snapshot, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			return Snapshot{}, err
		}
		s, err := Parse(b)
		if err != nil {
			return Snapshot{}, err
		}
		now := time.Now().UTC()
		for i := range s.Events {
			if s.Events[i].Time.IsZero() {
				s.Events[i].Time = now
			}
		}
		return s, nil
	}
}

// Parse reads a saved reading.
func Parse(out []byte) (Snapshot, error) {
	out = bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(out), []byte("\xef\xbb\xbf")))
	if len(out) == 0 {
		return Snapshot{}, errors.New("the saved reading is empty")
	}
	var s Snapshot
	if err := json.Unmarshal(out, &s); err != nil {
		return Snapshot{}, fmt.Errorf("parse the health reading: %w", err)
	}
	return s, nil
}
