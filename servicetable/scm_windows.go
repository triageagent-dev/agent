// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package servicetable

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// configTTL is how long a service's start type is trusted: it changes when
// somebody changes it, and reading it opens the service.
const configTTL = 10 * time.Minute

// perUser matches the instance of a per-user service, which ends in the
// logon session's id.
var perUser = regexp.MustCompile(`_[0-9a-f]{4,}$`)

type config struct {
	auto, triggered bool
	at              time.Time
}

type manager struct {
	mu      sync.Mutex
	configs map[string]config
}

// New returns the table of this computer's services.
func New() *Table {
	m := &manager{configs: map[string]config{}}
	return NewTable(m.list)
}

func (m *manager) list(context.Context) ([]Service, error) {
	scm, err := windows.OpenSCManager(nil, nil, windows.SC_MANAGER_CONNECT|windows.SC_MANAGER_ENUMERATE_SERVICE)
	if err != nil {
		return nil, fmt.Errorf("open the service manager: %w", err)
	}
	defer func() { _ = windows.CloseServiceHandle(scm) }()

	var buf []byte
	var needed, count, resume uint32
	var out []Service
	for {
		var ptr *byte
		if len(buf) > 0 {
			ptr = &buf[0]
		}
		err := windows.EnumServicesStatusEx(scm, windows.SC_ENUM_PROCESS_INFO, windows.SERVICE_WIN32,
			windows.SERVICE_STATE_ALL, ptr, uint32(len(buf)), &needed, &count, &resume, nil)
		if count > 0 {
			for _, e := range unsafe.Slice((*windows.ENUM_SERVICE_STATUS_PROCESS)(unsafe.Pointer(ptr)), count) {
				s := Service{
					Name:     windows.UTF16PtrToString(e.ServiceName),
					Display:  windows.UTF16PtrToString(e.DisplayName),
					State:    e.ServiceStatusProcess.CurrentState,
					ExitCode: e.ServiceStatusProcess.Win32ExitCode,
					PID:      e.ServiceStatusProcess.ProcessId,
				}
				s.PerUser = perUser.MatchString(s.Name)
				out = append(out, s)
			}
		}
		if err == nil {
			break
		}
		if !errors.Is(err, windows.ERROR_MORE_DATA) {
			return nil, fmt.Errorf("list services: %w", err)
		}
		buf = make([]byte, max(needed, 64*1024))
	}
	for i := range out {
		c := m.config(scm, out[i].Name)
		out[i].AutoStart, out[i].Triggered = c.auto, c.triggered
	}
	return out, nil
}

// config reads a service's start type and whether it has a trigger. A
// service that does not let itself be read is not selected by default.
func (m *manager) config(scm windows.Handle, name string) config {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.configs[name]; ok && time.Since(c.at) < configTTL {
		return c
	}
	c := config{at: time.Now()}
	p, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return c
	}
	h, err := windows.OpenService(scm, p, windows.SERVICE_QUERY_CONFIG)
	if err != nil {
		m.configs[name] = c
		return c
	}
	defer func() { _ = windows.CloseServiceHandle(h) }()

	var needed uint32
	_ = windows.QueryServiceConfig(h, nil, 0, &needed)
	if needed > 0 {
		b := make([]byte, needed)
		q := (*windows.QUERY_SERVICE_CONFIG)(unsafe.Pointer(&b[0]))
		if windows.QueryServiceConfig(h, q, needed, &needed) == nil {
			c.auto = q.StartType == windows.SERVICE_AUTO_START
		}
	}
	// The trigger information starts with the number of triggers.
	needed = 0
	_ = windows.QueryServiceConfig2(h, windows.SERVICE_CONFIG_TRIGGER_INFO, nil, 0, &needed)
	if needed >= 4 {
		b := make([]byte, needed)
		if windows.QueryServiceConfig2(h, windows.SERVICE_CONFIG_TRIGGER_INFO, &b[0], needed, &needed) == nil {
			c.triggered = *(*uint32)(unsafe.Pointer(&b[0])) > 0
		}
	}
	m.configs[name] = c
	return c
}
