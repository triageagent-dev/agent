// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package otlpreceiver

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// ProxyCert lets the receiver sit behind a load balancer that ends the
// sender's TLS connection itself and checks its client certificate there (an
// application load balancer with a web application firewall in front). The
// load balancer hands the sender's leaf certificate on in a request header,
// encoded as RFC 9440 says (":<base64 of the DER>:").
//
// The receiver does not take the load balancer's word for the certificate: it
// verifies the leaf against its own client CA, as it does a certificate of a
// direct connection, so a load balancer set up with a wider trust store admits
// nobody new. What it cannot check is that the sender holds the key: that
// was proved to the load balancer. So the header counts only on a connection
// from one of the load balancer's own addresses (From), and a request with
// the header more than once is refused: a sender cannot add a second
// certificate next to the one the load balancer set.
type ProxyCert struct {
	// Header is the request header that carries the leaf certificate, for
	// example "x-client-cert-leaf".
	Header string
	// From are the addresses the load balancer connects from.
	From []netip.Prefix
	// Roots is the client CA the leaf must chain to.
	Roots *x509.CertPool
}

// ParseProxyFrom reads a comma-separated list of address ranges.
func ParseProxyFrom(s string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, f := range strings.Split(s, ",") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		p, err := netip.ParsePrefix(f)
		if err != nil {
			a, aerr := netip.ParseAddr(f)
			if aerr != nil {
				return nil, fmt.Errorf("%q is not an address range", f)
			}
			p = netip.PrefixFrom(a, a.BitLen())
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

// fromProxy says whether the connection comes from the load balancer.
func (pc *ProxyCert) fromProxy(ctx context.Context) bool {
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return false
	}
	ap, err := netip.ParseAddrPort(p.Addr.String())
	if err != nil {
		return false
	}
	a := ap.Addr().Unmap()
	for _, pre := range pc.From {
		if pre.Contains(a) {
			return true
		}
	}
	return false
}

// principal returns the sender a load balancer vouches for. handled is false
// when the request is not one of the load balancer's with a certificate, and
// the caller goes on to its other ways of knowing a sender.
func (pc *ProxyCert) principal(ctx context.Context, now time.Time) (p Principal, handled bool, err error) {
	if pc == nil || pc.Header == "" || pc.Roots == nil || !pc.fromProxy(ctx) {
		return Principal{}, false, nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	vals := md.Get(pc.Header)
	if len(vals) == 0 || (len(vals) == 1 && strings.TrimSpace(vals[0]) == "") {
		return Principal{}, false, nil
	}
	if len(vals) > 1 {
		return Principal{}, true, errors.New("the client certificate header is given more than once")
	}
	leaf, err := parseHeaderCert(vals[0])
	if err != nil {
		return Principal{}, true, err
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots: pc.Roots, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		return Principal{}, true, fmt.Errorf("client certificate %q from the load balancer: %w", leaf.Subject.CommonName, err)
	}
	p, err = principalFromCert(leaf)
	return p, true, err
}

// parseHeaderCert reads one certificate of an RFC 9440 header value: the
// base64 of its DER between colons. A value with more than one item is
// refused.
func parseHeaderCert(v string) (*x509.Certificate, error) {
	v = strings.TrimSpace(v)
	if len(v) < 3 || v[0] != ':' || v[len(v)-1] != ':' || strings.ContainsAny(v, ", ") {
		return nil, errors.New("the client certificate header is not one RFC 9440 certificate")
	}
	der, err := base64.StdEncoding.DecodeString(v[1 : len(v)-1])
	if err != nil {
		return nil, errors.New("the client certificate header is not base64")
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, errors.New("the client certificate header holds no certificate")
	}
	return c, nil
}

// parseHeaderCertPEM reads the first certificate of a PEM text.
func parseHeaderCertPEM(text string) (*x509.Certificate, error) {
	block, _ := pem.Decode([]byte(text))
	if block == nil {
		return nil, errors.New("no PEM certificate")
	}
	return x509.ParseCertificate(block.Bytes)
}
