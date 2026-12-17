// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package winlive

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/triageagent-dev/agent/hosthealth"
)

var (
	wevtapi      = windows.NewLazySystemDLL("wevtapi.dll")
	evtSubscribe = wevtapi.NewProc("EvtSubscribe")
	evtRender    = wevtapi.NewProc("EvtRender")
	evtClose     = wevtapi.NewProc("EvtClose")
)

const (
	evtSubscribeToFutureEvents = 1
	evtSubscribeDeliver        = 1
	evtRenderXML               = 1
	// critical, error and warning entries of the two logs programs and
	// drivers write to.
	levels = "*[System[(Level=1 or Level=2 or Level=3)]]"
)

var channels = []string{"System", "Application"}

// extraEvery is how often the logs the marks name are looked up again.
const extraEvery = time.Minute

// The event log calls back on threads of its own; one callback serves the
// process, since Windows limits how many Go can make.
var (
	handlerMu sync.Mutex
	handler   func(hosthealth.Event)
	callback  = sync.OnceValue(func() uintptr { return windows.NewCallback(deliver) })
)

func deliver(action, _, event uintptr) uintptr {
	// The action is 32 bits; the rest of the register is not defined.
	if uint32(action) != evtSubscribeDeliver {
		return 0
	}
	buf := make([]uint16, 8192)
	for {
		var used, props uint32
		ok, _, err := evtRender.Call(0, event, evtRenderXML, uintptr(len(buf)*2),
			uintptr(unsafe.Pointer(&buf[0])), uintptr(unsafe.Pointer(&used)), uintptr(unsafe.Pointer(&props)))
		if ok != 0 {
			break
		}
		if !errors.Is(err, windows.ERROR_INSUFFICIENT_BUFFER) || int(used) <= len(buf)*2 {
			return 0
		}
		buf = make([]uint16, used/2+1)
	}
	e, err := hosthealth.ParseEventXML(windows.UTF16ToString(buf))
	if err != nil {
		return 0
	}
	handlerMu.Lock()
	h := handler
	handlerMu.Unlock()
	if h != nil {
		h(e)
	}
	return 0
}

// Subscribe calls handle for every new critical, error and warning entry of
// the System and Application logs, and of the logs extra names, until ctx
// ends. Windows pushes them: nothing is polled. A log of extra that cannot be
// followed is told to skipped, once.
func Subscribe(ctx context.Context, extra func() []string, skipped func(log string, err error),
	handle func(hosthealth.Event)) error {
	handlerMu.Lock()
	handler = handle
	handlerMu.Unlock()
	query, err := windows.UTF16PtrFromString(levels)
	if err != nil {
		return err
	}
	open := map[string]uintptr{}
	failed := map[string]bool{}
	defer func() {
		for _, h := range open {
			_, _, _ = evtClose.Call(h)
		}
	}()
	follow := func(channel string) error {
		name, err := windows.UTF16PtrFromString(channel)
		if err != nil {
			return err
		}
		h, _, err := evtSubscribe.Call(0, 0, uintptr(unsafe.Pointer(name)), uintptr(unsafe.Pointer(query)),
			0, 0, callback(), evtSubscribeToFutureEvents)
		if h == 0 {
			return fmt.Errorf("subscribe to the %s log: %w", channel, err)
		}
		open[channel] = h
		return nil
	}
	for _, channel := range channels {
		if err := follow(channel); err != nil {
			return err
		}
	}
	t := time.NewTicker(extraEvery)
	defer t.Stop()
	for {
		want := extra()
		for _, channel := range want {
			if _, ok := open[channel]; ok {
				continue
			}
			if err := follow(channel); err == nil {
				delete(failed, channel)
			} else if !failed[channel] {
				failed[channel] = true
				skipped(channel, err)
			}
		}
		for channel, h := range open {
			if !slices.Contains(channels, channel) && !slices.Contains(want, channel) {
				_, _, _ = evtClose.Call(h)
				delete(open, channel)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}
