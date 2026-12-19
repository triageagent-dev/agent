// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// enrollCertValidity is how long a computer's certificate is good for.
const enrollCertValidity = 365 * 24 * time.Hour

var notConnectorName = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// coreHelloURL is the core's connector hello route for the endpoint the
// agent reports to: wss://host/events/ws gives https://host/events/hello.
func coreHelloURL(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("no core address in %q", endpoint)
	}
	switch u.Scheme {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	default:
		return "", fmt.Errorf("core endpoint %q is neither ws nor wss", endpoint)
	}
	u.Path, u.RawQuery, u.Fragment = "/events/hello", "", ""
	return u.String(), nil
}

// coreTokenVerifier has the core say whether a token is an event source's
// token of tenant. It does so by the route such a source announces itself
// on: the core answers 200 only to a token of that workspace, and lists the
// laptops' way in among the workspace's connectors, heard from at every
// enrolment. The agent holds no secret of the core for this: the token is
// the caller's own.
func coreTokenVerifier(endpoint string, insecureTLS bool, tenant, cluster, version string) (func(context.Context, string) (string, error), error) {
	hello, err := coreHelloURL(endpoint)
	if err != nil {
		return nil, err
	}
	if tenant == "" {
		return nil, errors.New("enrolment needs the one workspace this agent serves")
	}
	name := strings.Trim(notConnectorName.ReplaceAllString("laptops-"+cluster, "-"), "-")
	if len(name) > 64 {
		name = name[:64]
	}
	body, err := json.Marshal(map[string]any{
		"name": name, "kind": "push", "runtime": "otlp-receiver", "version": version,
		"note": "computers enrol and report through this receiver",
	})
	if err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: insecureTLS}, //nolint:gosec // the operator's --core-insecure-skip-verify
	}}
	return func(ctx context.Context, token string) (string, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, hello, bytes.NewReader(body))
		if err != nil {
			return "", err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Tenant", tenant)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return "", errors.New("the core does not answer")
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		switch {
		case resp.StatusCode == http.StatusOK:
			return tenant, nil
		case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusBadRequest:
			return "", errors.New("the core does not know it for this workspace")
		default:
			return "", fmt.Errorf("the core answered %d", resp.StatusCode)
		}
	}, nil
}
