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
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/structpb"
)

// enrollMethod is the receiver's enrolment call (otlpreceiver/enroll.go):
// google.protobuf.Struct {token, name} in, {cert, key} out.
const enrollMethod = "/triageagent.fleet.v1.Enrollment/Enroll"

// enrolled says whether the computer holds its certificate.
func (e *Exporter) enrolled() bool {
	_, err := tls.LoadX509KeyPair(e.opts.CertFile, e.opts.KeyFile)
	return err == nil
}

// enroll gets the computer its client certificate for the token of its
// fleet and writes it beside its key, for the owner only. The token file is
// removed once the certificate is held: the certificate is the credential
// from then on.
func (e *Exporter) enroll(ctx context.Context) error {
	raw, err := os.ReadFile(e.opts.TokenFile)
	if err != nil {
		return fmt.Errorf("no certificate and no token to get one with: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return errors.New("the token file is empty")
	}
	req, err := structpb.NewStruct(map[string]any{"token": token, "name": e.opts.Host})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, exportTimeout)
	defer cancel()
	conn, err := grpc.NewClient(e.opts.Endpoint, grpc.WithTransportCredentials(e.creds))
	if err != nil {
		return err
	}
	defer conn.Close()
	resp := new(structpb.Struct)
	if err := conn.Invoke(ctx, enrollMethod, req, resp); err != nil {
		return fmt.Errorf("enrolment: %w", err)
	}
	cert, key := resp.GetFields()["cert"].GetStringValue(), resp.GetFields()["key"].GetStringValue()
	if _, err := tls.X509KeyPair([]byte(cert), []byte(key)); err != nil {
		return fmt.Errorf("enrolment answered no usable certificate: %w", err)
	}
	if err := e.keep(cert, key); err != nil {
		return err
	}
	_ = os.Remove(e.opts.TokenFile)
	e.opts.Log.Info("enrolled: the computer holds its certificate", "name", e.opts.Host)
	return nil
}

// keep writes a certificate beside its key, for the owner only: the key
// first, so a reader never finds a certificate without its key.
func (e *Exporter) keep(cert, key string) error {
	if _, err := tls.X509KeyPair([]byte(cert), []byte(key)); err != nil {
		return fmt.Errorf("no usable certificate: %w", err)
	}
	for _, f := range []struct{ path, body string }{{e.opts.KeyFile, key}, {e.opts.CertFile, cert}} {
		if err := os.MkdirAll(filepath.Dir(f.path), 0o700); err != nil {
			return err
		}
		tmp := f.path + ".tmp"
		if err := os.WriteFile(tmp, []byte(f.body), 0o600); err != nil {
			return err
		}
		if err := os.Rename(tmp, f.path); err != nil {
			return err
		}
	}
	return nil
}

// renewMethod is the receiver's renewal call: the certificate the call is
// made with is the request, {cert, key} the answer.
const renewMethod = "/triageagent.fleet.v1.Enrollment/Renew"

// renewRetry is the least time between two tries to renew.
const renewRetry = 24 * time.Hour

// renewDue says whether the certificate is in the last third of its life:
// a year's certificate renews four months before its end, so a laptop that
// is off for weeks still comes back in time.
func renewDue(certFile, keyFile string, now time.Time) bool {
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil || len(pair.Certificate) == 0 {
		return false
	}
	c, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return false
	}
	return c.NotAfter.Sub(now) < c.NotAfter.Sub(c.NotBefore)/3
}

// renew gets the computer its next certificate with the one it holds, when
// that one is due and the last try was not today. A failure leaves the held
// certificate in use and is tried again a day later.
func (e *Exporter) renew(ctx context.Context, conn *grpc.ClientConn) {
	now := time.Now()
	if e.opts.CertFile == "" || now.Sub(e.renewTried) < renewRetry || !renewDue(e.opts.CertFile, e.opts.KeyFile, now) {
		return
	}
	e.renewTried = now
	req, _ := structpb.NewStruct(map[string]any{"name": e.opts.Host})
	resp := new(structpb.Struct)
	if err := conn.Invoke(ctx, renewMethod, req, resp); err != nil {
		e.opts.Log.Info("the certificate is due and was not renewed; trying again in a day", "error", err.Error())
		return
	}
	if err := e.keep(resp.GetFields()["cert"].GetStringValue(), resp.GetFields()["key"].GetStringValue()); err != nil {
		e.opts.Log.Info("the renewed certificate was not kept", "error", err.Error())
		return
	}
	e.opts.Log.Info("renewed: the computer holds its next certificate", "name", e.opts.Host)
}
