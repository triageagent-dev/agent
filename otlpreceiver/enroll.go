// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package otlpreceiver

import (
	"context"
	"crypto/sha256"
	"errors"
	"regexp"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// Enrolment gives a computer of a fleet its client certificate. A fleet is
// installed by one command on every computer, so what the command carries is
// the workspace's token, not a certificate each: the computer sends the token
// once, the receiver has the core say whose it is, and answers with a
// certificate for that workspace under the computer's name. From then on the
// computer is known by the certificate, as any sender is.
//
// The call is one unary gRPC method on the receiver's own port, so it passes
// the same load balancer as the reports. Its messages are google.protobuf
// Struct: {token, name} in, {cert, key} out (PEM).
const (
	EnrollService = "triageagent.fleet.v1.Enrollment"
	EnrollMethod  = "/" + EnrollService + "/Enroll"
	// RenewMethod gives a computer that holds a certificate its next one.
	RenewMethod = "/" + EnrollService + "/Renew"

	// enrollVerified is how long the core's word on a token is kept, so a
	// fleet that installs in one hour asks the core once, and enrollRefused
	// how long its refusal is.
	enrollVerified = 5 * time.Minute
	enrollRefused  = 30 * time.Second
	// enrollPerSecond bounds the certificates signed in a second.
	enrollPerSecond = 50
	maxEnrollTokens = 256
)

var enrollName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// Enroller answers enrolment calls.
type Enroller struct {
	// Verify asks the core whose token this is: the workspace it may send
	// for, or an error when the core does not know it.
	Verify func(ctx context.Context, token string) (tenant string, err error)
	// Issue signs a client certificate for a computer of the workspace.
	Issue func(name, tenant string) (certPEM, keyPEM []byte, err error)
	// Sender says who calls, by the client certificate of the call. The
	// receiver sets it; without it nothing is renewed.
	Sender func(ctx context.Context) (Principal, error)
	Now    func() time.Time

	mu     sync.Mutex
	known  map[[sha256.Size]byte]enrollWord
	second time.Time
	signed int
}

type enrollWord struct {
	tenant string
	ok     bool
	until  time.Time
}

func (e *Enroller) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

// tenantOf is the workspace of a token, by the core's word or a recent one.
func (e *Enroller) tenantOf(ctx context.Context, token string) (string, error) {
	k := sha256.Sum256([]byte(token))
	now := e.now()
	e.mu.Lock()
	w, found := e.known[k]
	e.mu.Unlock()
	if found && now.Before(w.until) {
		if !w.ok {
			return "", errors.New("the token is not known to the core")
		}
		return w.tenant, nil
	}
	tenant, err := e.Verify(ctx, token)
	w = enrollWord{tenant: tenant, ok: err == nil, until: now.Add(enrollVerified)}
	if err != nil {
		w.until = now.Add(enrollRefused)
	}
	e.mu.Lock()
	if e.known == nil || len(e.known) >= maxEnrollTokens {
		e.known = map[[sha256.Size]byte]enrollWord{}
	}
	e.known[k] = w
	e.mu.Unlock()
	return tenant, err
}

// allow says whether one more certificate may be signed this second.
func (e *Enroller) allow() bool {
	now := e.now().Truncate(time.Second)
	e.mu.Lock()
	defer e.mu.Unlock()
	if !now.Equal(e.second) {
		e.second, e.signed = now, 0
	}
	e.signed++
	return e.signed <= enrollPerSecond
}

// Enroll is the method.
func (e *Enroller) Enroll(ctx context.Context, req *structpb.Struct) (*structpb.Struct, error) {
	f := req.GetFields()
	token, name := f["token"].GetStringValue(), f["name"].GetStringValue()
	if token == "" || len(token) > 512 {
		return nil, status.Error(codes.InvalidArgument, "a token is required")
	}
	if !enrollName.MatchString(name) {
		return nil, status.Error(codes.InvalidArgument, "name is the computer's name: letters, digits, dot, dash and underscore, at most 63")
	}
	if !e.allow() {
		return nil, status.Error(codes.ResourceExhausted, "too many computers enrol at once; try again")
	}
	tenant, err := e.tenantOf(ctx, token)
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, "the token is not accepted: "+err.Error())
	}
	cert, key, err := e.Issue(name, tenant)
	if err != nil {
		return nil, status.Error(codes.Internal, "no certificate could be made")
	}
	return structpb.NewStruct(map[string]any{"cert": string(cert), "key": string(key)})
}

// Renew gives a computer its next certificate: the same name and workspace
// as the certificate it calls with, which is its whole credential. No token
// and no word from the core are needed: the certificate chains to the CA
// that enrolment signs with.
func (e *Enroller) Renew(ctx context.Context, _ *structpb.Struct) (*structpb.Struct, error) {
	if e.Sender == nil {
		return nil, status.Error(codes.Unimplemented, "certificates are not renewed here")
	}
	p, err := e.Sender(ctx)
	if err != nil || len(p.Tenants) != 1 || !enrollName.MatchString(p.Name) {
		return nil, status.Error(codes.PermissionDenied, "a computer renews with its own certificate")
	}
	if !e.allow() {
		return nil, status.Error(codes.ResourceExhausted, "too many computers renew at once; try again")
	}
	cert, key, err := e.Issue(p.Name, p.Tenants[0])
	if err != nil {
		return nil, status.Error(codes.Internal, "no certificate could be made")
	}
	return structpb.NewStruct(map[string]any{"cert": string(cert), "key": string(key)})
}

// method wraps one call of the service for gRPC.
func (e *Enroller) method(name, full string, call func(context.Context, *structpb.Struct) (*structpb.Struct, error)) grpc.MethodDesc {
	return grpc.MethodDesc{
		MethodName: name,
		Handler: func(_ any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := new(structpb.Struct)
			if err := dec(in); err != nil {
				return nil, err
			}
			if interceptor == nil {
				return call(ctx, in)
			}
			return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: e, FullMethod: full},
				func(ctx context.Context, req any) (any, error) { return call(ctx, req.(*structpb.Struct)) })
		},
	}
}

// register adds the methods to the receiver's gRPC server.
func (e *Enroller) register(srv *grpc.Server) {
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: EnrollService,
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			e.method("Enroll", EnrollMethod, e.Enroll),
			e.method("Renew", RenewMethod, e.Renew),
		},
		Metadata: "triageagent/fleet/v1/enrollment",
	}, e)
}
