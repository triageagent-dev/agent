// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package otlpreceiver

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestEnroller_ATokenOfTheWorkspaceGetsAComputerItsCertificate(t *testing.T) {
	caCert, caKey, err := newClientCA()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	asked := 0
	e := &Enroller{
		Now: func() time.Time { return now },
		Verify: func(_ context.Context, token string) (string, error) {
			asked++
			if token != "good" {
				return "", errors.New("unknown")
			}
			return "ws-a", nil
		},
		Issue: func(name, tenant string) ([]byte, []byte, error) {
			return IssueClientCert(caCert, caKey, "", name, []string{tenant}, time.Hour)
		},
	}
	call := func(token, name string) (*structpb.Struct, error) {
		req, _ := structpb.NewStruct(map[string]any{"token": token, "name": name})
		return e.Enroll(context.Background(), req)
	}
	resp, err := call("good", "lap-1")
	if err != nil {
		t.Fatalf("enrol: %v", err)
	}
	// The certificate names the computer and its workspace, as the receiver reads a sender.
	c, err := parseHeaderCertPEM(resp.GetFields()["cert"].GetStringValue())
	if err != nil {
		t.Fatal(err)
	}
	p, err := principalFromCert(c)
	if err != nil || p.Name != "lap-1" || len(p.Tenants) != 1 || p.Tenants[0] != "ws-a" {
		t.Fatalf("the certificate reads as %+v, err %v", p, err)
	}
	if resp.GetFields()["key"].GetStringValue() == "" {
		t.Fatal("no key came with the certificate")
	}
	// A fleet asks the core once, not once a laptop.
	if _, err := call("good", "lap-2"); err != nil || asked != 1 {
		t.Fatalf("second laptop: err %v, the core was asked %d times", err, asked)
	}
	// An unknown token is refused, and the core is not asked again at once.
	for range 2 {
		if _, err := call("bad", "lap-3"); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("an unknown token: %v", err)
		}
	}
	if asked != 2 {
		t.Fatalf("the core was asked %d times, want 2", asked)
	}
	// A name that is no computer's name, or no token at all.
	if _, err := call("good", "../x"); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a bad name: %v", err)
	}
	if _, err := call("", "lap-1"); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("no token: %v", err)
	}
	// More than a second's worth at once is told to try again.
	var refused bool
	for range enrollPerSecond + 5 {
		if _, err := call("good", "lap-9"); status.Code(err) == codes.ResourceExhausted {
			refused = true
		}
	}
	if !refused {
		t.Fatal("a burst of enrolments was all signed")
	}
}

// A computer renews with the certificate it holds: the next one names the
// same computer and workspace, whatever name the call claims. A caller with
// no certificate, or one that names no single workspace, gets none.
func TestEnroller_AComputerRenewsWithItsOwnCertificate(t *testing.T) {
	caCert, caKey, err := newClientCA()
	if err != nil {
		t.Fatal(err)
	}
	who := Principal{Name: "lap-1", Forwarder: true, Tenants: []string{"ws-a"}}
	var whoErr error
	e := &Enroller{
		Issue: func(name, tenant string) ([]byte, []byte, error) {
			return IssueClientCert(caCert, caKey, "", name, []string{tenant}, time.Hour)
		},
		Sender: func(context.Context) (Principal, error) { return who, whoErr },
	}
	req, _ := structpb.NewStruct(map[string]any{"name": "someone-else"})
	resp, err := e.Renew(context.Background(), req)
	if err != nil {
		t.Fatalf("renew: %v", err)
	}
	c, err := parseHeaderCertPEM(resp.GetFields()["cert"].GetStringValue())
	if err != nil {
		t.Fatal(err)
	}
	p, err := principalFromCert(c)
	if err != nil || p.Name != "lap-1" || len(p.Tenants) != 1 || p.Tenants[0] != "ws-a" {
		t.Fatalf("the renewed certificate names %+v (%v)", p, err)
	}
	who = Principal{Name: "collector", Forwarder: true}
	if _, err := e.Renew(context.Background(), req); err == nil {
		t.Error("a sender with no workspace was given a certificate")
	}
	who, whoErr = Principal{}, errors.New("no certificate")
	if _, err := e.Renew(context.Background(), req); err == nil {
		t.Error("a caller with no certificate was given one")
	}
	e.Sender = nil
	if _, err := e.Renew(context.Background(), req); err == nil {
		t.Error("renewal without a way to know the caller")
	}
}
