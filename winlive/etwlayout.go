// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package winlive

// The ETW structures of evntrace.h and evntcons.h as 64-bit Windows lays them
// out (amd64 and arm64, the only targets). No build tags, so a test checks
// the offsets on any 64-bit machine.

type guid struct {
	Data1        uint32
	Data2, Data3 uint16
	Data4        [8]byte
}

// wnodeHeader is WNODE_HEADER.
type wnodeHeader struct {
	BufferSize        uint32
	ProviderID        uint32
	HistoricalContext uint64
	TimeStamp         int64
	GUID              guid
	ClientContext     uint32
	Flags             uint32
}

// traceProperties is EVENT_TRACE_PROPERTIES.
type traceProperties struct {
	Wnode               wnodeHeader
	BufferSize          uint32
	MinimumBuffers      uint32
	MaximumBuffers      uint32
	MaximumFileSize     uint32
	LogFileMode         uint32
	FlushTimer          uint32
	EnableFlags         uint32
	AgeLimit            int32
	NumberOfBuffers     uint32
	FreeBuffers         uint32
	EventsLost          uint32
	BuffersWritten      uint32
	LogBuffersLost      uint32
	RealTimeBuffersLost uint32
	LoggerThreadID      uintptr
	LogFileNameOffset   uint32
	LoggerNameOffset    uint32
}

// traceLogfile is EVENT_TRACE_LOGFILEW. The members the agent does not use
// are opaque: CurrentEvent (EVENT_TRACE, 88 bytes) and LogfileHeader
// (TRACE_LOGFILE_HEADER, 280 bytes).
type traceLogfile struct {
	LogFileName      *uint16
	LoggerName       *uint16
	CurrentTime      int64
	BuffersRead      uint32
	ProcessTraceMode uint32
	currentEvent     [11]uint64
	logfileHeader    [35]uint64
	BufferCallback   uintptr
	BufferSize       uint32
	Filled           uint32
	EventsLost       uint32
	EventCallback    uintptr
	IsKernelTrace    uint32
	Context          uintptr
}

// eventDescriptor is EVENT_DESCRIPTOR.
type eventDescriptor struct {
	ID      uint16
	Version uint8
	Channel uint8
	Level   uint8
	Opcode  uint8
	Task    uint16
	Keyword uint64
}

// eventRecord is EVENT_RECORD with its EVENT_HEADER.
type eventRecord struct {
	Size              uint16
	HeaderType        uint16
	Flags             uint16
	EventProperty     uint16
	ThreadID          uint32
	ProcessID         uint32
	TimeStamp         int64
	ProviderID        guid
	Descriptor        eventDescriptor
	ProcessorTime     uint64
	ActivityID        guid
	BufferContext     uint32
	ExtendedDataCount uint16
	UserDataLength    uint16
	ExtendedData      uintptr
	UserData          uintptr
	UserContext       uintptr
}

// propertyDescriptor is PROPERTY_DATA_DESCRIPTOR.
type propertyDescriptor struct {
	PropertyName uint64
	ArrayIndex   uint32
	Reserved     uint32
}
