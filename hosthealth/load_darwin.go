// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package hosthealth

import (
	"context"
	"errors"
	"os/exec"
	"runtime"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// ifTypeEther is IFT_ETHER: Ethernet and Wi-Fi. A tunnel's traffic is on one
// of those too and is not counted twice.
const ifTypeEther = 0x6

// readLoad reads the kernel's counters. The processor time is the sum of the
// processes' own (ps): macOS gives the whole only to a program built with
// its C library.
func readLoad(ctx context.Context, note func(string, error)) *Load {
	l := &Load{Cores: runtime.NumCPU()}
	if out, err := exec.CommandContext(ctx, "/bin/ps", "-axo", "time=").Output(); err != nil {
		note("processor load", err)
	} else if v, ok := psCPUSeconds(string(out)); ok {
		l.CPUSeconds = &v
	}

	total, err := unix.SysctlUint64("hw.memsize")
	note("memory size", err)
	page, pages := float64(unix.Getpagesize()), 0.0
	var missing error
	// What the system can hand out without taking it from a program: free
	// pages, and those that hold only a copy of a file or can be dropped.
	for _, name := range []string{"vm.page_free_count", "vm.page_speculative_count", "vm.page_purgeable_count", "vm.page_pageable_external_count"} {
		v, err := unix.SysctlUint32(name)
		missing = errors.Join(missing, err)
		pages += float64(v)
	}
	note("memory in use", missing)
	if err == nil && missing == nil && total > 0 {
		t := float64(total)
		u := max(0, t-pages*page)
		l.MemoryTotal, l.MemoryUsed = &t, &u
	}

	if in, out, err := interfaceBytes(); err != nil {
		note("network counters", err)
	} else {
		l.NetIn, l.NetOut = &in, &out
	}
	return l
}

// interfaceBytes adds the counters of the Ethernet and Wi-Fi adapters from
// the kernel's interface list.
func interfaceBytes() (in, out float64, err error) {
	b, err := unix.SysctlRaw("net.route.0.0", 0, unix.NET_RT_IFLIST2, 0)
	if err != nil {
		return 0, 0, err
	}
	found := false
	for len(b) >= 4 {
		n := int(*(*uint16)(unsafe.Pointer(&b[0])))
		if n < 4 || n > len(b) {
			break
		}
		if b[3] == unix.RTM_IFINFO2 && n >= int(unsafe.Sizeof(unix.IfMsghdr2{})) {
			m := (*unix.IfMsghdr2)(unsafe.Pointer(&b[0]))
			if m.Data.Type == ifTypeEther {
				in, out, found = in+float64(m.Data.Ibytes), out+float64(m.Data.Obytes), true
			}
		}
		b = b[n:]
	}
	if !found {
		return 0, 0, errors.New("no adapter")
	}
	return in, out, nil
}

// bootTime reads when the kernel started.
func bootTime(note func(string, error)) *time.Time {
	tv, err := unix.SysctlTimeval("kern.boottime")
	note("start time", err)
	if err != nil || tv.Sec == 0 {
		return nil
	}
	t := time.Unix(int64(tv.Sec), int64(tv.Usec)*1000)
	return &t
}
