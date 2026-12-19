// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package fleet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/go-logr/logr"
	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/triageagent-dev/agent/push"
)

const (
	// settle joins the parts that change in one reading into one report.
	settle = 2 * time.Second
	// exportTimeout bounds one export.
	exportTimeout = 15 * time.Second
	// retryAfter is the wait after a report that did not arrive.
	retryAfter = 30 * time.Second
)

// ExporterOptions configures an Exporter.
type ExporterOptions struct {
	// Endpoint is the OTLP/gRPC receiver, host:port.
	Endpoint string
	// CertFile and KeyFile are the client certificate the receiver knows the
	// sender by; CAFile the CA its serving certificate is checked against
	// (the system's when empty); ServerName the name on that certificate
	// when it is not the endpoint's host.
	CertFile, KeyFile, CAFile, ServerName string
	// TokenFile holds the token of the computer's fleet. A computer with no
	// certificate in CertFile yet sends it to the receiver once and is
	// given one (enroll.go).
	TokenFile string
	// Insecure sends without TLS, to a receiver that authenticates nobody.
	Insecure bool
	// Host is the computer's name; SpotVersion the spot's version.
	Host, SpotVersion string
	// Interval is how often to report when nothing changed.
	Interval time.Duration
	Log      logr.Logger
}

// Exporter reports one computer over OTLP: its parts as a metric, its
// findings as log records. No connection is held between two reports.
type Exporter struct {
	opts  ExporterOptions
	creds credentials.TransportCredentials

	mu      sync.Mutex
	parts   map[string]push.AppEvent
	up      bool
	changed chan struct{}
	// renewTried is when the certificate's renewal was last tried.
	renewTried time.Time
}

// NewExporter returns an exporter for the computer.
func NewExporter(o ExporterOptions) (*Exporter, error) {
	if o.Endpoint == "" || o.Host == "" {
		return nil, errors.New("fleet: the exporter needs an endpoint and the computer's name")
	}
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	e := &Exporter{opts: o, parts: map[string]push.AppEvent{}, changed: make(chan struct{}, 1), creds: insecure.NewCredentials()}
	if o.Insecure {
		return e, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: o.ServerName}
	if o.CAFile != "" {
		pem, err := os.ReadFile(o.CAFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s holds no certificate", o.CAFile)
		}
	}
	if o.CertFile != "" {
		// Read at every connection: a renewed certificate is used without a
		// restart.
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			c, err := tls.LoadX509KeyPair(o.CertFile, o.KeyFile)
			if err != nil && o.TokenFile != "" {
				// Not enrolled yet: the enrolment call goes without one.
				return &tls.Certificate{}, nil
			}
			return &c, err
		}
		if _, err := tls.LoadX509KeyPair(o.CertFile, o.KeyFile); err != nil && o.TokenFile == "" {
			return nil, err
		}
	}
	e.creds = credentials.NewTLS(cfg)
	return e, nil
}

// Link implements what the health monitor asks of a transport: there is one
// "connection", and it is up when the last export arrived.
func (e *Exporter) Link() (connection uint64, up bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return 1, e.up
}

// Tap returns src with every event also kept for the reports.
func (e *Exporter) Tap(src push.AppSource) push.AppSource { return tap{e, src} }

type tap struct {
	e   *Exporter
	src push.AppSource
}

func (t tap) Watch(ctx context.Context, emit func(push.AppEvent)) error {
	return t.src.Watch(ctx, func(ev push.AppEvent) {
		t.e.mu.Lock()
		key := ev.Kind + "/" + ev.Name
		if ev.Deleted {
			delete(t.e.parts, key)
		} else {
			t.e.parts[key] = ev
		}
		t.e.mu.Unlock()
		select {
		case t.e.changed <- struct{}{}:
		default:
		}
		emit(ev)
	})
}

func (e *Exporter) report() Report {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := Report{Host: e.opts.Host, SpotVersion: e.opts.SpotVersion}
	for _, ev := range e.parts {
		r.Parts = append(r.Parts, Part{Name: ev.Name, Kind: ev.Kind, Ready: ev.Ready, Note: ev.Note})
		if ev.Description != "" {
			r.Description, r.Build = ev.Description, ev.Version
		}
	}
	sort.Slice(r.Parts, func(i, j int) bool { return r.Parts[i].Name < r.Parts[j].Name })
	return r
}

// export opens a connection, runs call on it and closes it.
func (e *Exporter) export(ctx context.Context, call func(context.Context, *grpc.ClientConn) error) error {
	var err error
	if e.opts.TokenFile != "" && !e.enrolled() {
		err = e.enroll(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, exportTimeout)
	defer cancel()
	if err == nil {
		var conn *grpc.ClientConn
		if conn, err = grpc.NewClient(e.opts.Endpoint, grpc.WithTransportCredentials(e.creds)); err == nil {
			defer conn.Close()
			if err = call(ctx, conn); err == nil {
				e.renew(ctx, conn)
			}
		}
	}
	e.mu.Lock()
	e.up = err == nil
	e.mu.Unlock()
	return err
}

// Report sends the computer's state now.
func (e *Exporter) Report(ctx context.Context) error {
	r := e.report()
	if len(r.Parts) == 0 {
		return nil // nothing was read yet
	}
	return e.export(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		resp, err := collectormetrics.NewMetricsServiceClient(conn).Export(ctx, r.Metrics(time.Now()))
		if err == nil && resp.GetPartialSuccess().GetRejectedDataPoints() > 0 {
			err = fmt.Errorf("the receiver refused %d points: %s", resp.GetPartialSuccess().GetRejectedDataPoints(),
				resp.GetPartialSuccess().GetErrorMessage())
		}
		return err
	})
}

// Send exports one finding as a log record and reports whether it arrived.
func (e *Exporter) Send(ev push.HostEvent) bool {
	part := ev.Name
	if part == e.opts.Host {
		part = "" // the computer itself: the message names the part
	}
	err := e.export(context.Background(), func(ctx context.Context, conn *grpc.ClientConn) error {
		_, err := collectorlogs.NewLogsServiceClient(conn).Export(ctx, Logs(time.Now(), e.opts.Host,
			[]Warning{{Part: part, Kind: ev.Kind, Reason: ev.Reason, Message: ev.Message}}))
		return err
	})
	if err != nil {
		e.opts.Log.V(1).Info("a finding did not arrive", "error", err.Error())
	}
	return err == nil
}

// Run reports when something changed and every interval, until ctx ends.
func (e *Exporter) Run(ctx context.Context) error {
	var due <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-e.changed:
			if due == nil {
				due = time.After(settle)
			}
			continue
		case <-due:
		case <-time.After(e.opts.Interval):
		}
		due = nil
		if err := e.Report(ctx); err != nil && ctx.Err() == nil {
			e.opts.Log.Info("the report did not arrive; trying again", "error", err.Error(), "after", retryAfter.String())
			due = time.After(retryAfter)
		}
	}
}
