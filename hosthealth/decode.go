// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"encoding/binary"
	"encoding/xml"
	"fmt"
	"math"
	"regexp"
	"time"
)

// What Windows hands back as bytes, turned into values. No build tags: a
// wrong offset here is found by a test on any machine.

const (
	// eventFields is how many data values of an event are kept: the fault is
	// in the first ones, and later ones hold paths.
	eventFields = 4

	nvmeHealthLen  = 512
	batteryInfoLen = 36
)

// accountField matches the names of event values that name a person, such as
// TargetUserName, SubjectUserSid or AccountName.
var accountField = regexp.MustCompile(`(?i)(?:user|account|login)(?:name|id|sid)?$|[a-z]Sid$`)

// ParseEventXML reads one event as the Windows event log renders it. A value
// that names a person is masked.
func ParseEventXML(doc string) (Event, error) {
	var x struct {
		System struct {
			Provider struct {
				Name string `xml:"Name,attr"`
			} `xml:"Provider"`
			EventID   int    `xml:"EventID"`
			Level     int    `xml:"Level"`
			Channel   string `xml:"Channel"`
			Execution struct {
				PID uint32 `xml:"ProcessID,attr"`
			} `xml:"Execution"`
			TimeCreated struct {
				SystemTime string `xml:"SystemTime,attr"`
			} `xml:"TimeCreated"`
		} `xml:"System"`
		Data []struct {
			Name  string `xml:"Name,attr"`
			Value string `xml:",chardata"`
		} `xml:"EventData>Data"`
	}
	if err := xml.Unmarshal([]byte(doc), &x); err != nil {
		return Event{}, fmt.Errorf("parse event: %w", err)
	}
	at, err := time.Parse(time.RFC3339Nano, x.System.TimeCreated.SystemTime)
	if err != nil {
		return Event{}, fmt.Errorf("event time: %w", err)
	}
	if len(x.Data) > eventFields {
		x.Data = x.Data[:eventFields]
	}
	data := make([]string, len(x.Data))
	for i, d := range x.Data {
		data[i] = d.Value
		if accountField.MatchString(d.Name) && d.Value != "" {
			data[i] = "***"
		}
	}
	return Event{Provider: x.System.Provider.Name, ID: x.System.EventID, Level: x.System.Level,
		Channel: x.System.Channel, PID: x.System.Execution.PID, Time: at, Data: data}, nil
}

// applyNVMeHealth reads the NVMe SMART / health log page (log 02h) into d.
func applyNVMeHealth(d *Disk, page []byte) bool {
	if len(page) < nvmeHealthLen {
		return false
	}
	// Critical warning bits: spare low, temperature, reliability degraded,
	// read only, volatile backup failed.
	switch warn := page[0]; {
	case warn&(1<<2|1<<3) != 0:
		d.Health = "Unhealthy"
	case warn&(1<<0|1<<4) != 0:
		d.Health = "Warning"
	default:
		d.Health = "Healthy"
	}
	if k := binary.LittleEndian.Uint16(page[1:3]); k > 0 {
		c := float64(k) - 273
		d.Temperature = &c
	}
	wear := float64(page[5])
	d.Wear = &wear
	hours := uint128(page[128:144])
	d.PowerOnHours = &hours
	media := uint128(page[160:176])
	d.ReadErrors = &media
	return true
}

func uint128(b []byte) float64 {
	return float64(binary.LittleEndian.Uint64(b[:8])) + float64(binary.LittleEndian.Uint64(b[8:16]))*math.Pow(2, 64)
}

// parseBatteryInfo reads a BATTERY_INFORMATION structure.
func parseBatteryInfo(b []byte) (Battery, bool) {
	if len(b) < batteryInfoLen {
		return Battery{}, false
	}
	at := func(off int) *float64 {
		v := binary.LittleEndian.Uint32(b[off:])
		if v == 0 || v == math.MaxUint32 {
			return nil
		}
		f := float64(v)
		return &f
	}
	return Battery{DesignCapacity: at(12), FullCapacity: at(16), CycleCount: at(32)}, true
}
