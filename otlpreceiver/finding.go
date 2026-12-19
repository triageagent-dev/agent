// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package otlpreceiver

import (
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

// FindingScope is the instrumentation scope of the log records a computer's
// spot sends for what its health check found (fleet/wire.go).
const FindingScope = "triage.computer"

// maxFindingText bounds what is passed on of one record.
const maxFindingText = 1000

// Finding is one warning of a computer: which part it is about, the reason
// as a CamelCase word and the message as the computer wrote it.
type Finding struct {
	// Namespace is the computer's place as the receiver files it (qualified
	// with its workspace); Host its name.
	Namespace, Host string
	// Part and Kind name the part ("volume-data", "Volume"); empty is the
	// computer itself.
	Part, Kind string
	Reason     string
	Message    string
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// findingsOf reads the findings out of one admitted resource's records.
func findingsOf(resource *resourcepb.Resource, rl *logspb.ResourceLogs) []Finding {
	var out []Finding
	ns, host := attr(resource.GetAttributes(), nsAttr), attr(resource.GetAttributes(), "host.name")
	for _, sl := range rl.GetScopeLogs() {
		if sl.GetScope().GetName() != FindingScope {
			continue
		}
		for _, rec := range sl.GetLogRecords() {
			f := Finding{Namespace: ns, Host: host, Message: clip(rec.GetBody().GetStringValue(), maxFindingText),
				Reason: clip(attr(rec.GetAttributes(), "reason"), 100), Part: clip(attr(rec.GetAttributes(), "part"), 100), Kind: clip(attr(rec.GetAttributes(), "kind"), 40)}
			if f.Reason == "" || f.Message == "" || len(out) >= 32 {
				continue
			}
			out = append(out, f)
		}
	}
	return out
}
