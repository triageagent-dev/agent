// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package otlpreceiver

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"math/big"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// testCA returns a CA pool and a function that issues a client certificate
// for a tenant, as RFC 9440 header text.
func testCA(t *testing.T) (*x509.CertPool, func(cn, tenant string) string) {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caT := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caT, caT, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := x509.ParseCertificate(caDER)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return pool, func(cn, tenant string) string {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		u, _ := url.Parse("spiffe://triage-agent/tenant/" + tenant)
		tpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: cn},
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
			URIs: []*url.URL{u}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
		der, err := x509.CreateCertificate(rand.Reader, tpl, ca, &k.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return ":" + base64.StdEncoding.EncodeToString(der) + ":"
	}
}

func proxyCtx(from string, header ...string) context.Context {
	ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP(from), Port: 4000}})
	md := metadata.MD{}
	for _, h := range header {
		md.Append("x-client-cert-leaf", h)
	}
	return metadata.NewIncomingContext(ctx, md)
}

func TestProxyCert_TheLoadBalancersCertificateNamesTheSender(t *testing.T) {
	pool, issue := testCA(t)
	_, foreign := testCA(t)
	from, err := ParseProxyFrom("35.191.0.0/16, 130.211.0.0/22")
	if err != nil {
		t.Fatal(err)
	}
	pc := &ProxyCert{Header: "x-client-cert-leaf", From: from, Roots: pool}
	now := time.Now()

	p, handled, err := pc.principal(proxyCtx("35.191.3.4", issue("lap-1", "ws-a")), now)
	if err != nil || !handled || p.Name != "lap-1" || len(p.Tenants) != 1 || p.Tenants[0] != "ws-a" {
		t.Fatalf("from the load balancer: %+v handled=%v err=%v", p, handled, err)
	}
	// The same header from any other address is not looked at.
	if _, handled, _ := pc.principal(proxyCtx("10.0.0.7", issue("lap-1", "ws-a")), now); handled {
		t.Fatal("a header from an address that is not the load balancer's was taken")
	}
	// No header: the caller goes on to a token.
	if _, handled, _ := pc.principal(proxyCtx("35.191.3.4"), now); handled {
		t.Fatal("a request without the header was handled")
	}
	// A certificate of another CA is refused, though the load balancer passed it.
	if _, handled, err := pc.principal(proxyCtx("35.191.3.4", foreign("lap-x", "ws-a")), now); !handled || err == nil {
		t.Fatalf("a foreign certificate: handled=%v err=%v", handled, err)
	}
	// An expired one too.
	if _, _, err := pc.principal(proxyCtx("35.191.3.4", issue("lap-1", "ws-a")), now.Add(2*time.Hour)); err == nil {
		t.Fatal("an expired certificate was taken")
	}
	// Two headers: the sender added one of its own.
	_, handled, err = pc.principal(proxyCtx("35.191.3.4", issue("lap-2", "ws-b"), issue("lap-1", "ws-a")), now)
	if !handled || err == nil || !strings.Contains(err.Error(), "more than once") {
		t.Fatalf("two headers: handled=%v err=%v", handled, err)
	}
	if _, _, err := pc.principal(proxyCtx("35.191.3.4", "not a certificate"), now); err == nil {
		t.Fatal("text that is no certificate was taken")
	}
	// A receiver without the option takes no header at all.
	var none *ProxyCert
	if _, handled, _ := none.principal(proxyCtx("35.191.3.4", issue("lap-1", "ws-a")), now); handled {
		t.Fatal("a receiver without the option handled the header")
	}
}
