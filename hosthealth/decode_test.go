// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"encoding/binary"
	"slices"
	"strings"
	"testing"
)

func TestParseEventXML(t *testing.T) {
	e, err := parseEventXML(`<Event xmlns='http://schemas.microsoft.com/win/2004/08/events/event'>
<System><Provider Name='Application Error'/><EventID Qualifiers='0'>1000</EventID>
<TimeCreated SystemTime='2026-03-19T10:00:00.1234567Z'/></System>
<EventData><Data Name='AppName'>editor.exe</Data><Data>1.0</Data><Data>x</Data><Data>m.dll</Data><Data>C:\Users\alice\editor.exe</Data></EventData></Event>`)
	if err != nil {
		t.Fatal(err)
	}
	if e.Provider != "Application Error" || e.ID != 1000 || e.Time.Year() != 2026 ||
		!slices.Equal(e.Data, []string{"editor.exe", "1.0", "x", "m.dll"}) {
		t.Fatalf("event = %+v", e)
	}
	for _, bad := range []string{"", "<Event>", "<Event><System/></Event>"} {
		if _, err := parseEventXML(bad); err == nil {
			t.Errorf("parseEventXML(%q) accepted", bad)
		}
	}
}

func TestApplyNVMeHealth(t *testing.T) {
	page := make([]byte, nvmeHealthLen)
	binary.LittleEndian.PutUint16(page[1:], 273+44)
	page[5] = 17
	binary.LittleEndian.PutUint64(page[128:], 1234)
	binary.LittleEndian.PutUint64(page[160:], 3)
	var d Disk
	if !applyNVMeHealth(&d, page) {
		t.Fatal("a full page was refused")
	}
	if d.Health != "Healthy" || *d.Temperature != 44 || *d.Wear != 17 || *d.PowerOnHours != 1234 || *d.ReadErrors != 3 {
		t.Fatalf("disk = %s %v %v %v %v", d.Health, *d.Temperature, *d.Wear, *d.PowerOnHours, *d.ReadErrors)
	}
	for warn, want := range map[byte]string{1: "Warning", 2: "Healthy", 4: "Unhealthy", 8: "Unhealthy", 16: "Warning"} {
		page[0] = warn
		applyNVMeHealth(&d, page)
		if d.Health != want {
			t.Errorf("warning bits %d = %s, want %s", warn, d.Health, want)
		}
	}
	if applyNVMeHealth(&d, page[:100]) {
		t.Error("a short page was accepted")
	}
}

func TestParseBatteryInfo(t *testing.T) {
	b := make([]byte, batteryInfoLen)
	binary.LittleEndian.PutUint32(b[12:], 57000)
	binary.LittleEndian.PutUint32(b[16:], 45000)
	got, ok := parseBatteryInfo(b)
	if !ok || *got.DesignCapacity != 57000 || *got.FullCapacity != 45000 || got.CycleCount != nil {
		t.Fatalf("battery = %+v %v", got, ok)
	}
	if _, ok := parseBatteryInfo(b[:20]); ok {
		t.Error("a short structure was accepted")
	}
}

func TestEventQueriesAreReportedByARule(t *testing.T) {
	for _, q := range eventQueries {
		if x := q.xpath(); !strings.Contains(x, q.provider) || !strings.Contains(x, "<= 604800000") {
			t.Errorf("xpath = %s", x)
		}
		for _, id := range q.ids {
			kind := kindOf(Event{Provider: q.provider, ID: id})
			if _, ok := rules[kind]; !ok && kind != KindProgramCrash && kind != KindServiceCrash {
				t.Errorf("event %s %d is read and no rule reports it", q.provider, id)
			}
		}
	}
}
