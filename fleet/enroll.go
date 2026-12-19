// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package fleet

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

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
	_ = os.Remove(e.opts.TokenFile)
	e.opts.Log.Info("enrolled: the computer holds its certificate", "name", e.opts.Host)
	return nil
}
