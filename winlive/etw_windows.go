// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package winlive

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	advapi32       = windows.NewLazySystemDLL("advapi32.dll")
	startTrace     = advapi32.NewProc("StartTraceW")
	controlTrace   = advapi32.NewProc("ControlTraceW")
	enableTraceEx2 = advapi32.NewProc("EnableTraceEx2")
	openTrace      = advapi32.NewProc("OpenTraceW")
	processTrace   = advapi32.NewProc("ProcessTrace")
	closeTrace     = advapi32.NewProc("CloseTrace")

	tdh                = windows.NewLazySystemDLL("tdh.dll")
	tdhGetPropertySize = tdh.NewProc("TdhGetPropertySize")
	tdhGetProperty     = tdh.NewProc("TdhGetProperty")
)

// httpService is the provider Microsoft-Windows-HttpService: the system's web
// server, which IIS and other applications answer through.
var httpService = guid{0xdd5ef90a, 0x6398, 0x47a4, [8]byte{0xad, 0x34, 0x4d, 0xce, 0xcd, 0xef, 0x79, 0x5f}}

const (
	sessionName = "triage-spot-http"

	wnodeFlagTracedGUID   = 0x00020000
	eventTraceRealTime    = 0x00000100
	processTraceEventRec  = 0x10000000
	clientContextSysTime  = 2
	controlStop           = 1
	enableProvider        = 1
	traceLevelInformation = 4
	// fileTimeEpoch is 1970 in the 100 ns steps a FILETIME counts from 1601.
	fileTimeEpoch = 116444736000000000
	// requestKeywords are HTTP_KEYWORD_REQUEST and HTTP_KEYWORD_RESPONSE.
	requestKeywords = 0x2 | 0x4

	// The HttpService events a request is read from, as Windows Server 2025
	// writes them. Event 1, the receipt, is not one: it carries the
	// connection's activity id, and the request's own begins after it.
	eventParse       = 2  // begins the request: HttpVerb, Url
	eventDeliver     = 3  // RequestQueueName, Url
	eventResponse    = 4  // StatusCode
	eventFastResp    = 8  // StatusCode
	eventSent        = 10 // HttpStatus; the only status of a rejected request
	eventFromCache   = 16 // answered by the system; no status
	eventNotModified = 17 // the same
	eventRejected    = 64 // RequestQueueName: its application is stopped or full
)

// session is the properties block with the session's name after it.
type session struct {
	traceProperties
	name [64]uint16
}

func newSession() *session {
	s := &session{}
	s.Wnode.BufferSize = uint32(unsafe.Sizeof(*s))
	s.Wnode.Flags = wnodeFlagTracedGUID
	s.Wnode.ClientContext = clientContextSysTime
	s.LogFileMode = eventTraceRealTime
	s.LoggerNameOffset = uint32(unsafe.Offsetof(s.name))
	s.BufferSize, s.MinimumBuffers, s.MaximumBuffers, s.FlushTimer = 64, 2, 8, 1
	return s
}

var (
	sinkMu  sync.Mutex
	sink    *Requests
	onEvent = sync.OnceValue(func() uintptr { return windows.NewCallback(traced) })
)

// Trace follows the web server's requests into r until ctx ends. It needs
// the system's or an administrator's rights.
func Trace(ctx context.Context, r *Requests) error {
	sinkMu.Lock()
	sink = r
	sinkMu.Unlock()
	name, err := windows.UTF16PtrFromString(sessionName)
	if err != nil {
		return err
	}
	stop := func() {
		s := newSession()
		_, _, _ = controlTrace.Call(0, uintptr(unsafe.Pointer(name)), uintptr(unsafe.Pointer(s)), controlStop)
	}
	var handle uint64
	for attempt := 0; ; attempt++ {
		s := newSession()
		status, _, _ := startTrace.Call(uintptr(unsafe.Pointer(&handle)), uintptr(unsafe.Pointer(name)),
			uintptr(unsafe.Pointer(s)))
		if status == 0 {
			break
		}
		// A session an earlier run left behind outlives its process.
		if syscall.Errno(status) == windows.ERROR_ALREADY_EXISTS && attempt == 0 {
			stop()
			continue
		}
		return fmt.Errorf("start the trace session: %w", syscall.Errno(status))
	}
	defer stop()
	provider := httpService
	if status, _, _ := enableTraceEx2.Call(uintptr(handle), uintptr(unsafe.Pointer(&provider)), enableProvider,
		traceLevelInformation, requestKeywords, 0, 0, 0); status != 0 {
		return fmt.Errorf("enable the web server's events: %w", syscall.Errno(status))
	}
	log := traceLogfile{LoggerName: name, ProcessTraceMode: eventTraceRealTime | processTraceEventRec,
		EventCallback: onEvent()}
	consumer, _, err := openTrace.Call(uintptr(unsafe.Pointer(&log)))
	if uint64(consumer) == ^uint64(0) {
		return fmt.Errorf("open the trace: %w", err)
	}
	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		h := uint64(consumer)
		status, _, _ := processTrace.Call(uintptr(unsafe.Pointer(&h)), 1, 0, 0)
		if status != 0 {
			done <- fmt.Errorf("read the trace: %w", syscall.Errno(status))
			return
		}
		done <- errors.New("the trace ended")
	}()
	select {
	case err := <-done:
		_, _, _ = closeTrace.Call(consumer)
		return err
	case <-ctx.Done():
		stop()
		_, _, _ = closeTrace.Call(consumer)
		<-done //nolint:errcheck // the trace was asked to end
		return nil
	}
}

// property reads one named value of an event.
func property(e *eventRecord, name string) []byte {
	p, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return nil
	}
	var pin runtime.Pinner
	pin.Pin(p)
	defer pin.Unpin()
	d := propertyDescriptor{PropertyName: uint64(uintptr(unsafe.Pointer(p))), ArrayIndex: ^uint32(0)}
	var size uint32
	if status, _, _ := tdhGetPropertySize.Call(uintptr(unsafe.Pointer(e)), 0, 0, 1, uintptr(unsafe.Pointer(&d)),
		uintptr(unsafe.Pointer(&size))); status != 0 || size == 0 || size > 1<<16 {
		return nil
	}
	b := make([]byte, size)
	if status, _, _ := tdhGetProperty.Call(uintptr(unsafe.Pointer(e)), 0, 0, 1, uintptr(unsafe.Pointer(&d)),
		uintptr(size), uintptr(unsafe.Pointer(&b[0]))); status != 0 {
		return nil
	}
	return b
}

func wide(b []byte) string {
	u := make([]uint16, len(b)/2)
	for i := range u {
		u[i] = binary.LittleEndian.Uint16(b[2*i:])
	}
	return windows.UTF16ToString(u)
}

func number(b []byte) int {
	switch len(b) {
	case 2:
		return int(binary.LittleEndian.Uint16(b))
	case 4:
		return int(binary.LittleEndian.Uint32(b))
	}
	return 0
}

// verbs are the HTTP_VERB values of http.h.
var verbs = map[int]string{3: "OPTIONS", 4: "GET", 5: "HEAD", 6: "POST", 7: "PUT", 8: "DELETE", 9: "TRACE", 10: "CONNECT"}

// traced takes one event record. The record's memory is the trace's and is
// valid only during the call.
func traced(record uintptr) uintptr {
	e := *(**eventRecord)(unsafe.Pointer(&record))
	if e.ProviderID != httpService {
		return 0
	}
	sinkMu.Lock()
	r := sink
	sinkMu.Unlock()
	if r == nil {
		return 0
	}
	var h HTTPEvent
	switch e.Descriptor.ID {
	case eventParse:
		h.Start = true
		h.URL = wide(property(e, "Url"))
		h.Method = verbs[number(property(e, "HttpVerb"))]
	case eventDeliver, eventRejected:
		h.Queue = wide(property(e, "RequestQueueName"))
	case eventResponse, eventFastResp:
		h.Status = number(property(e, "StatusCode"))
	case eventSent:
		h.Status = number(property(e, "HttpStatus"))
	case eventFromCache, eventNotModified:
		h.End = true
	default:
		return 0
	}
	// The events of one request share its activity id.
	binary.LittleEndian.PutUint32(h.Key[0:], e.ActivityID.Data1)
	binary.LittleEndian.PutUint16(h.Key[4:], e.ActivityID.Data2)
	binary.LittleEndian.PutUint16(h.Key[6:], e.ActivityID.Data3)
	copy(h.Key[8:], e.ActivityID.Data4[:])
	if h.Key == ([16]byte{}) {
		return 0
	}
	h.At = time.Unix(0, (e.TimeStamp-fileTimeEpoch)*100)
	r.Add(h)
	return 0
}
