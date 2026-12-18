// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"errors"
	"runtime"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	kernel32                 = windows.NewLazySystemDLL("kernel32.dll")
	procGetSystemTimes       = kernel32.NewProc("GetSystemTimes")
	procGlobalMemoryStatusEx = kernel32.NewProc("GlobalMemoryStatusEx")
	iphlpapi                 = windows.NewLazySystemDLL("iphlpapi.dll")
	procFreeMibTable         = iphlpapi.NewProc("FreeMibTable")
)

// memoryStatus is MEMORYSTATUSEX.
type memoryStatus struct {
	length               uint32
	load                 uint32
	totalPhys, availPhys uint64
	totalPage, availPage uint64
	totalVirt, availVirt uint64
	availExtendedVirtual uint64
}

const (
	ifTypeLoopback = 24
	// hardwareInterface is the first bit of a row's flags: an adapter that
	// is a device, not a filter or a tunnel on top of one.
	hardwareInterface = 1
)

func filetimeSeconds(f windows.Filetime) float64 {
	return float64(uint64(f.HighDateTime)<<32|uint64(f.LowDateTime)) / 1e7
}

// readLoad asks Windows for its own counters.
func readLoad(note func(string, error)) *Load {
	l := &Load{Cores: runtime.NumCPU()}

	// Kernel time includes the idle time.
	var idle, kernel, user windows.Filetime
	if r, _, err := procGetSystemTimes.Call(uintptr(unsafe.Pointer(&idle)), uintptr(unsafe.Pointer(&kernel)), uintptr(unsafe.Pointer(&user))); r == 0 {
		note("processor load", err)
	} else {
		v := filetimeSeconds(kernel) + filetimeSeconds(user) - filetimeSeconds(idle)
		l.CPUSeconds = &v
	}

	m := memoryStatus{}
	m.length = uint32(unsafe.Sizeof(m))
	if r, _, err := procGlobalMemoryStatusEx.Call(uintptr(unsafe.Pointer(&m))); r == 0 {
		note("memory in use", err)
	} else if m.totalPhys > 0 {
		total, used := float64(m.totalPhys), float64(m.totalPhys-m.availPhys)
		l.MemoryTotal, l.MemoryUsed = &total, &used
	}

	if in, out, err := adapterBytes(); err != nil {
		note("network counters", err)
	} else {
		l.NetIn, l.NetOut = &in, &out
	}
	return l
}

// adapterBytes adds the counters of the hardware adapters.
func adapterBytes() (in, out float64, err error) {
	var table *windows.MibIfTable2
	if err := windows.GetIfTable2Ex(windows.MibIfEntryNormal, &table); err != nil {
		return 0, 0, err
	}
	defer procFreeMibTable.Call(uintptr(unsafe.Pointer(table)))
	rows := unsafe.Slice(&table.Table[0], table.NumEntries)
	found := false
	for i := range rows {
		r := &rows[i]
		if r.Type == ifTypeLoopback || r.InterfaceAndOperStatusFlags&hardwareInterface == 0 {
			continue
		}
		in, out, found = in+float64(r.InOctets), out+float64(r.OutOctets), true
	}
	if !found {
		return 0, 0, errors.New("no adapter")
	}
	return in, out, nil
}

// bootTime is now less the time Windows has been up. Windows that starts
// fast keeps counting over a shutdown; the log tells those.
func bootTime() *time.Time {
	t := time.Now().Add(-windows.DurationSinceBoot())
	return &t
}
