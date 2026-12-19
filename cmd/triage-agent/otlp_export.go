// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"time"

	"github.com/go-logr/logr"

	"github.com/triageagent-dev/agent/fleet"
)

// exportFlags make a computer report over OTLP to an agent's OTLP receiver
// instead of holding a connection to the core (--export-otlp-*).
type exportFlags struct {
	endpoint, cert, key, ca, serverName, token string
	insecure                                   bool
	interval                                   time.Duration
}

// otlpExporter is the computer's OTLP side: nil when it reports to the core
// itself.
func (o hostOptions) otlpExporter(log logr.Logger) (*fleet.Exporter, error) {
	f := o.export
	if f.endpoint == "" {
		return nil, nil
	}
	return fleet.NewExporter(fleet.ExporterOptions{Endpoint: f.endpoint, CertFile: f.cert, KeyFile: f.key, CAFile: f.ca, TokenFile: f.token,
		ServerName: f.serverName, Insecure: f.insecure, Host: o.cluster, SpotVersion: appVersion(), Interval: f.interval,
		Log: log.WithName("otlp-export")})
}
