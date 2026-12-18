// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

// Package fleet is how a computer reports over OTLP instead of holding a
// connection to the core: its spot exports what the computer is made of as an
// OTLP metric, and its findings as OTLP log records, to the OTLP receiver of
// an agent. That agent is the one the core knows: fifty thousand laptops are
// then one connection to the core and one agent record, not fifty thousand
// of each.
package fleet

import (
	"sort"
	"strconv"
	"time"

	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"github.com/triageagent-dev/agent/metricset"
)

// What a check-in is made of.
const (
	scopeName = "triage.computer"
	// MetricPart has one point per part of the computer: 1 when it is ready.
	MetricPart = "triage.computer.part"

	attrPart   = "part"
	attrKind   = "kind"
	attrNote   = "note"
	attrReason = "reason"
	// attrReport numbers the report a point is of, by its time: a note is
	// an attribute, so a new note is a new series, and the old one stays at
	// the receiver until it expires.
	attrReport      = "report"
	attrHost        = "host.name"
	attrNamespace   = "k8s.namespace.name"
	attrVersion     = "triage.spot.version"
	attrDescription = "triage.computer.description"
	attrBuild       = "os.version"
)

// Limits of one report; a part or a text past them is cut, not refused.
const (
	MaxParts = 64
	MaxNote  = 500
	MaxName  = 100
)

// Part is one part of a computer as it reports it.
type Part struct {
	Name  string `json:"name"`
	Kind  string `json:"kind,omitempty"`
	Ready bool   `json:"ready"`
	Note  string `json:"note,omitempty"`
}

// Report is a computer's whole state at one moment: every part it has. A
// part that is not in it is gone.
type Report struct {
	// Host is the computer's name. It is also the namespace its parts are
	// placed in, so two computers' disks are two.
	Host        string `json:"host,omitempty"`
	Description string `json:"description,omitempty"`
	// Build is the operating system's version; SpotVersion the spot's own.
	Build       string `json:"build,omitempty"`
	SpotVersion string `json:"spotVersion,omitempty"`
	Parts       []Part `json:"parts"`
	// At is when the report was made.
	At time.Time `json:"at"`
}

// Warning is one finding of a computer.
type Warning struct {
	Part, Kind, Reason, Message string
}

func str(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func attrs(kv []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(kv))
	for _, a := range kv {
		if a != nil {
			out[a.GetKey()] = a.GetValue().GetStringValue()
		}
	}
	return out
}

func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	// Not in the middle of a character.
	for n > 0 && s[n]&0xC0 == 0x80 {
		n--
	}
	return s[:n]
}

func (r Report) resource() *resourcepb.Resource {
	// No service.name: the computer is one application, not a service of
	// its own beside it.
	kv := []*commonpb.KeyValue{str(attrHost, r.Host), str(attrNamespace, r.Host)}
	for k, v := range map[string]string{attrVersion: r.SpotVersion, attrDescription: r.Description, attrBuild: r.Build} {
		if v != "" {
			kv = append(kv, str(k, v))
		}
	}
	return &resourcepb.Resource{Attributes: kv}
}

// Metrics is the report as an OTLP export.
func (r Report) Metrics(now time.Time) *collectormetrics.ExportMetricsServiceRequest {
	points := make([]*metricspb.NumberDataPoint, 0, len(r.Parts))
	for _, p := range r.Parts {
		v := int64(0)
		if p.Ready {
			v = 1
		}
		kv := []*commonpb.KeyValue{str(attrPart, p.Name), str(attrKind, p.Kind), str(attrReport, strconv.FormatInt(now.Unix(), 10))}
		if p.Note != "" {
			kv = append(kv, str(attrNote, p.Note))
		}
		points = append(points, &metricspb.NumberDataPoint{Attributes: kv, TimeUnixNano: uint64(now.UnixNano()),
			Value: &metricspb.NumberDataPoint_AsInt{AsInt: v}})
	}
	return &collectormetrics.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource: r.resource(),
		ScopeMetrics: []*metricspb.ScopeMetrics{{
			Scope: &commonpb.InstrumentationScope{Name: scopeName},
			Metrics: []*metricspb.Metric{{Name: MetricPart, Unit: "1",
				Description: "A part of the computer: 1 when it is ready.",
				Data:        &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}}}},
		}},
	}}}
}

// ReportsOf reads the computers out of what a receiver holds, by the
// namespace each is placed in (qualified with its tenant when the sender's
// certificate names one). Of a part reported more than once the newest
// report counts.
func ReportsOf(set metricset.Set) map[string]Report {
	m := set.Get(MetricPart)
	if m == nil {
		return nil
	}
	type newest struct {
		part Part
		at   int64
	}
	parts := map[string]map[string]newest{}
	out := map[string]Report{}
	for _, p := range m.Points {
		ns, name := p.Attr(attrNamespace), p.Attr(attrPart)
		if ns == "" || name == "" || p.Attr(attrHost) == "" {
			continue
		}
		at, _ := strconv.ParseInt(p.Attr(attrReport), 10, 64)
		if parts[ns] == nil {
			parts[ns] = map[string]newest{}
		}
		key := p.Attr(attrKind) + "/" + name
		if old, ok := parts[ns][key]; ok && old.at >= at {
			continue
		}
		parts[ns][key] = newest{Part{Name: cut(name, MaxName), Kind: cut(p.Attr(attrKind), MaxName), Ready: p.Value != 0,
			Note: cut(p.Attr(attrNote), MaxNote)}, at}
		if r := out[ns]; at >= r.At.Unix() {
			out[ns] = Report{Host: cut(p.Attr(attrHost), MaxName), Description: cut(p.Attr(attrDescription), MaxNote),
				Build: cut(p.Attr(attrBuild), MaxName), SpotVersion: cut(p.Attr(attrVersion), MaxName), At: time.Unix(at, 0)}
		}
	}
	for ns, r := range out {
		for _, n := range parts[ns] {
			// A part the newest report does not have is gone.
			if n.at == r.At.Unix() && len(r.Parts) < MaxParts {
				r.Parts = append(r.Parts, n.part)
			}
		}
		sort.Slice(r.Parts, func(i, j int) bool { return r.Parts[i].Name < r.Parts[j].Name })
		out[ns] = r
	}
	return out
}

// Logs is the warnings as an OTLP export.
func Logs(now time.Time, host string, ws []Warning) *collectorlogs.ExportLogsServiceRequest {
	records := make([]*logspb.LogRecord, 0, len(ws))
	for _, w := range ws {
		records = append(records, &logspb.LogRecord{
			TimeUnixNano: uint64(now.UnixNano()), SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_WARN, SeverityText: "WARN",
			Body:       &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: w.Message}},
			Attributes: []*commonpb.KeyValue{str(attrReason, w.Reason), str(attrPart, w.Part), str(attrKind, w.Kind)},
		})
	}
	return &collectorlogs.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  Report{Host: host}.resource(),
		ScopeLogs: []*logspb.ScopeLogs{{Scope: &commonpb.InstrumentationScope{Name: scopeName}, LogRecords: records}},
	}}}
}
