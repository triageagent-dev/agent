// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Device control codes (winioctl.h, poclass.h).
const (
	ioctlStorageQueryProperty  = 0x002D1400
	ioctlStoragePredictFailure = 0x002D1100
	ioctlBatteryQueryTag       = 0x00294040
	ioctlBatteryQueryInfo      = 0x00294044

	propertyDevice           = 0  // StorageDeviceProperty
	propertyProtocolSpecific = 50 // StorageDeviceProtocolSpecificProperty
	protocolNVMe             = 3
	nvmeDataTypeLogPage      = 2
	nvmeLogHealth            = 2
	protocolSpecificLen      = 40 // STORAGE_PROTOCOL_SPECIFIC_DATA

	maxDisks = 32
)

// batteryInterface is GUID_DEVICE_BATTERY.
var batteryInterface = windows.GUID{Data1: 0x72631e54, Data2: 0x78a4, Data3: 0x11d0,
	Data4: [8]byte{0xbc, 0xf7, 0x00, 0xaa, 0x00, 0xb7, 0xb3, 0x2a}}

// Native reads this computer. No program is started: the event log, the
// drives, the disks and the battery are asked directly.
func Native(ctx context.Context) (Snapshot, error) {
	var s Snapshot
	note := func(part string, err error) {
		if err != nil {
			s.Errors = append(s.Errors, part+": "+err.Error())
		}
	}
	var err error
	s.Volumes, err = volumes()
	note("drives", err)
	s.Disks, err = disks()
	note("disks", err)
	s.Batteries, err = batteries()
	note("battery", err)
	for _, q := range eventQueries {
		if ctx.Err() != nil {
			return s, ctx.Err()
		}
		events, err := queryEvents(q)
		note("events of "+q.provider, err)
		s.Events = append(s.Events, events...)
	}
	s.Load = readLoad(note)
	s.Boot = bootTime()
	return s, nil
}

func volumes() ([]Volume, error) {
	mask, err := windows.GetLogicalDrives()
	if err != nil {
		return nil, err
	}
	var out []Volume
	for i := range 26 {
		if mask&(1<<i) == 0 {
			continue
		}
		id := string(rune('A'+i)) + ":"
		root, err := windows.UTF16PtrFromString(id + `\`)
		if err != nil || windows.GetDriveType(root) != windows.DRIVE_FIXED {
			continue
		}
		var avail, total, free uint64
		if windows.GetDiskFreeSpaceEx(root, &avail, &total, &free) != nil {
			continue // locked or not formatted
		}
		size, left := float64(total), float64(free)
		out = append(out, Volume{ID: id, Size: &size, Free: &left})
	}
	return out, nil
}

// openDevice opens a device for control calls, asking for read and write
// where allowed and for nothing otherwise.
func openDevice(path string) (windows.Handle, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, err
	}
	const share = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE
	h, err := windows.CreateFile(p, windows.GENERIC_READ|windows.GENERIC_WRITE, share, nil, windows.OPEN_EXISTING, 0, 0)
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		h, err = windows.CreateFile(p, 0, share, nil, windows.OPEN_EXISTING, 0, 0)
	}
	return h, err
}

func control(h windows.Handle, code uint32, in, out []byte) (int, error) {
	var n uint32
	var inp *byte
	if len(in) > 0 {
		inp = &in[0]
	}
	err := windows.DeviceIoControl(h, code, inp, uint32(len(in)), &out[0], uint32(len(out)), &n, nil)
	return int(n), err
}

func disks() ([]Disk, error) {
	var out []Disk
	var firstErr error
	for i := range maxDisks {
		h, err := openDevice(fmt.Sprintf(`\\.\PhysicalDrive%d`, i))
		if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) {
			continue
		}
		if err != nil {
			firstErr = cmpErr(firstErr, fmt.Errorf("drive %d: %w", i, err))
			continue
		}
		d, err := disk(h, i)
		_ = windows.CloseHandle(h)
		if err != nil {
			firstErr = cmpErr(firstErr, fmt.Errorf("drive %d: %w", i, err))
			continue
		}
		out = append(out, d)
	}
	return out, firstErr
}

func cmpErr(first, next error) error {
	if first != nil {
		return first
	}
	return next
}

// disk reads one physical disk: its description, then the NVMe health log,
// or Windows' own failure prediction for other disks.
func disk(h windows.Handle, number int) (Disk, error) {
	query := make([]byte, 12)
	binary.LittleEndian.PutUint32(query, propertyDevice)
	desc := make([]byte, 1024)
	n, err := control(h, ioctlStorageQueryProperty, query, desc)
	if err != nil || n < 36 {
		return Disk{}, fmt.Errorf("describe: %w", err)
	}
	desc = desc[:n]
	d := Disk{ID: fmt.Sprint(number), Bus: busName(binary.LittleEndian.Uint32(desc[28:]))}
	d.Model = strings.TrimSpace(cString(desc, binary.LittleEndian.Uint32(desc[12:])) + " " +
		cString(desc, binary.LittleEndian.Uint32(desc[16:])))
	if removable(d) {
		return d, nil
	}
	if d.Bus == "NVMe" {
		// A STORAGE_PROPERTY_QUERY whose parameters, at offset 8, are the
		// protocol-specific request; the page comes back after it.
		b := make([]byte, 8+protocolSpecificLen+nvmeHealthLen)
		le := binary.LittleEndian
		le.PutUint32(b[0:], propertyProtocolSpecific)
		le.PutUint32(b[8:], protocolNVMe)
		le.PutUint32(b[12:], nvmeDataTypeLogPage)
		le.PutUint32(b[16:], nvmeLogHealth)
		le.PutUint32(b[24:], protocolSpecificLen)
		le.PutUint32(b[28:], nvmeHealthLen)
		if n, err := control(h, ioctlStorageQueryProperty, b, b); err == nil && n >= len(b) {
			applyNVMeHealth(&d, b[8+protocolSpecificLen:])
			return d, nil
		}
	}
	predict := make([]byte, 516)
	if n, err := control(h, ioctlStoragePredictFailure, nil, predict); err == nil && n >= 4 {
		d.Health = "Healthy"
		if binary.LittleEndian.Uint32(predict) != 0 {
			d.Health = "Unhealthy"
		}
	}
	return d, nil
}

// cString is the NUL-ended ASCII string at off in b.
func cString(b []byte, off uint32) string {
	if off == 0 || int(off) >= len(b) {
		return ""
	}
	s, _, _ := strings.Cut(string(b[off:]), "\x00")
	return strings.TrimSpace(s)
}

// busName names a STORAGE_BUS_TYPE.
func busName(t uint32) string {
	switch t {
	case 3:
		return "ATA"
	case 7:
		return "USB"
	case 8:
		return "RAID"
	case 10:
		return "SAS"
	case 11:
		return "SATA"
	case 12:
		return "SD"
	case 17:
		return "NVMe"
	}
	return fmt.Sprintf("bus%d", t)
}

func batteries() ([]Battery, error) {
	paths, err := windows.CM_Get_Device_Interface_List("", &batteryInterface, windows.CM_GET_DEVICE_INTERFACE_LIST_PRESENT)
	if errors.Is(err, windows.ERROR_NO_SUCH_DEVICE_INTERFACE) {
		return nil, nil // a computer without a battery
	}
	if err != nil {
		return nil, err
	}
	var out []Battery
	var firstErr error
	for _, path := range paths {
		b, err := battery(path)
		if err != nil {
			firstErr = cmpErr(firstErr, err)
			continue
		}
		out = append(out, b)
	}
	return out, firstErr
}

func battery(path string) (Battery, error) {
	h, err := openDevice(path)
	if err != nil {
		return Battery{}, err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	wait, tag := make([]byte, 4), make([]byte, 4)
	if _, err := control(h, ioctlBatteryQueryTag, wait, tag); err != nil {
		return Battery{}, fmt.Errorf("battery tag: %w", err)
	}
	// BATTERY_QUERY_INFORMATION: tag, level (0 is BatteryInformation), rate.
	query := make([]byte, 12)
	copy(query, tag)
	info := make([]byte, batteryInfoLen)
	n, err := control(h, ioctlBatteryQueryInfo, query, info)
	if err != nil {
		return Battery{}, fmt.Errorf("battery information: %w", err)
	}
	b, ok := parseBatteryInfo(info[:n])
	if !ok {
		return Battery{}, fmt.Errorf("battery information: %d bytes", n)
	}
	return b, nil
}

// ---- event log (wevtapi) ----

var (
	wevtapi   = windows.NewLazySystemDLL("wevtapi.dll")
	evtQuery  = wevtapi.NewProc("EvtQuery")
	evtNext   = wevtapi.NewProc("EvtNext")
	evtRender = wevtapi.NewProc("EvtRender")
	evtClose  = wevtapi.NewProc("EvtClose")
)

const (
	evtQueryChannelPath = 0x1
	evtQueryNewestFirst = 0x200
	evtRenderXML        = 1
	// eventsPerProvider bounds one reading after a flood.
	eventsPerProvider = 200
)

func queryEvents(q eventQuery) ([]Event, error) {
	channel, err := windows.UTF16PtrFromString(q.channel)
	if err != nil {
		return nil, err
	}
	xpath, err := windows.UTF16PtrFromString(q.xpath())
	if err != nil {
		return nil, err
	}
	set, _, err := evtQuery.Call(0, uintptr(unsafe.Pointer(channel)), uintptr(unsafe.Pointer(xpath)),
		evtQueryChannelPath|evtQueryNewestFirst)
	if set == 0 {
		return nil, err
	}
	defer func() { _, _, _ = evtClose.Call(set) }()

	var out []Event
	handles := make([]uintptr, 16)
	buf := make([]uint16, 4096)
	for len(out) < eventsPerProvider {
		var n uint32
		ok, _, err := evtNext.Call(set, uintptr(len(handles)), uintptr(unsafe.Pointer(&handles[0])), 5000, 0,
			uintptr(unsafe.Pointer(&n)))
		if ok == 0 {
			if errors.Is(err, windows.ERROR_NO_MORE_ITEMS) {
				break
			}
			return out, err
		}
		for _, h := range handles[:n] {
			doc, err := render(h, &buf)
			_, _, _ = evtClose.Call(h)
			if err != nil {
				continue
			}
			if e, err := ParseEventXML(doc); err == nil {
				out = append(out, e)
			}
		}
	}
	return out, nil
}

// render writes one event as XML into buf, growing it as needed.
func render(event uintptr, buf *[]uint16) (string, error) {
	for {
		var used, props uint32
		ok, _, err := evtRender.Call(0, event, evtRenderXML, uintptr(len(*buf)*2),
			uintptr(unsafe.Pointer(&(*buf)[0])), uintptr(unsafe.Pointer(&used)), uintptr(unsafe.Pointer(&props)))
		if ok != 0 {
			return windows.UTF16ToString((*buf)[:used/2]), nil
		}
		if !errors.Is(err, windows.ERROR_INSUFFICIENT_BUFFER) || int(used) <= len(*buf)*2 {
			return "", err
		}
		*buf = make([]uint16, used/2+1)
	}
}
