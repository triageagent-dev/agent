// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package winlive

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"github.com/triageagent-dev/agent/metricset"
)

const (
	// otherService takes requests no queue or process names.
	otherService = "http"
	// A request with no answer after this long is forgotten.
	requestExpiry = 5 * time.Minute
	maxInFlight   = 10000
	expireEvery   = 10 * time.Second
	maxRoutes     = 50
	otherRoute    = "other"
)

// durationBounds are the histogram's upper bounds in seconds.
var durationBounds = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// HTTPEvent is what one HTTP.sys trace event tells. A request is several
// events under one Key; the values it does not carry are zero.
type HTTPEvent struct {
	Key [16]byte
	// Start is the event a request begins with, End one that finishes it
	// without telling its status: an answer from the system's own cache.
	Start, End bool
	At         time.Time
	Queue      string // the request queue: an IIS application pool's name
	URL        string
	Method     string
	Status     int
}

type request struct {
	start        time.Time
	queue, route string
	method       string
}

type seriesKey struct {
	service, method, route string
	status                 int
}

type histogram struct {
	count   uint64
	sum     float64
	buckets []uint64
}

// Requests joins the trace events of each request and counts the finished
// ones per service, route and status. It is a sensorstream.RoleSource in the
// shape the eBPF role reports, so the request collector reads it unchanged.
type Requests struct {
	namespace string
	// Watched says whether a service's requests are counted; nil counts all.
	Watched func(service string) bool
	// Skipped is called once for each service that answered and is not
	// watched, so its owner can see its name.
	Skipped func(service string)
	// Failed is called for each request of a watched service that ended in
	// a server error.
	Failed func(service, method, route string, status int)

	mu      sync.Mutex
	skipped map[string]bool
	open    map[[16]byte]*request
	series  map[seriesKey]*histogram
	routes  map[string]map[string]bool
	started time.Time
	expired time.Time // when expire last ran
}

// NewRequests returns an empty counter reporting under namespace.
func NewRequests(namespace string) *Requests {
	return &Requests{namespace: namespace, open: map[[16]byte]*request{}, series: map[seriesKey]*histogram{},
		routes: map[string]map[string]bool{}, skipped: map[string]bool{}, started: time.Now()}
}

// Add takes one event. Only the starting event opens a request, and it
// replaces an older one under its key: the system goes on writing events
// after the answer, and uses keys again.
func (r *Requests) Add(e HTTPEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	q := r.open[e.Key]
	if e.Start {
		if q == nil && len(r.open) >= maxInFlight {
			if e.At.Sub(r.expired) > expireEvery {
				r.expire(e.At)
			}
			if len(r.open) >= maxInFlight {
				return
			}
		}
		q = &request{start: e.At}
		r.open[e.Key] = q
	}
	if q == nil {
		return
	}
	if e.End {
		delete(r.open, e.Key)
		return
	}
	if e.Queue != "" {
		q.queue = e.Queue
	}
	if e.Method != "" {
		q.method = e.Method
	}
	if e.URL != "" {
		q.route = Route(e.URL)
	}
	if e.Status == 0 {
		return
	}
	delete(r.open, e.Key)
	r.count(q, e.Status, e.At.Sub(q.start).Seconds())
}

func (r *Requests) expire(now time.Time) {
	r.expired = now
	for k, q := range r.open {
		if now.Sub(q.start) > requestExpiry {
			delete(r.open, k)
		}
	}
}

func (r *Requests) count(q *request, status int, seconds float64) {
	service := appName(q.queue)
	if service == "" {
		service = otherService
	}
	if r.Watched != nil && !r.Watched(service) {
		if !r.skipped[service] && len(r.skipped) < maxRoutes {
			r.skipped[service] = true
			if r.Skipped != nil {
				r.Skipped(service)
			}
		}
		return
	}
	route := q.route
	seen := r.routes[service]
	if seen == nil {
		seen = map[string]bool{}
		r.routes[service] = seen
	}
	if !seen[route] {
		if len(seen) >= maxRoutes {
			route = otherRoute
		} else {
			seen[route] = true
		}
	}
	if status >= 500 && r.Failed != nil {
		r.Failed(service, q.method, route, status)
	}
	k := seriesKey{service, q.method, route, status}
	h := r.series[k]
	if h == nil {
		h = &histogram{buckets: make([]uint64, len(durationBounds)+1)}
		r.series[k] = h
	}
	seconds = max(seconds, 0)
	h.count++
	h.sum += seconds
	i, _ := slices.BinarySearch(durationBounds, seconds)
	h.buckets[i]++
}

// Route keeps a URL's path without its values: at most three segments, with
// numbers and long identifiers replaced, and no query. Both keep the series
// few and keep what a URL holds about a person on the computer.
func Route(url string) string {
	if i := strings.Index(url, "://"); i >= 0 {
		url = url[i+3:]
		if j := strings.IndexByte(url, '/'); j >= 0 {
			url = url[j:]
		} else {
			url = "/"
		}
	}
	url, _, _ = strings.Cut(url, "?")
	url, _, _ = strings.Cut(url, "#")
	parts := strings.Split(strings.Trim(url, "/"), "/")
	if len(parts) > 3 {
		parts = parts[:3]
	}
	for i, p := range parts {
		digits := 0
		for _, c := range p {
			if c >= '0' && c <= '9' {
				digits++
			}
		}
		if len(p) > 0 && (digits == len(p) || len(p) >= 16 && digits >= 4 || strings.ContainsAny(p, "@%=")) {
			parts[i] = ":id"
		}
	}
	return "/" + strings.ToLower(strings.Join(parts, "/"))
}

func appName(queue string) string {
	return strings.Map(func(c rune) rune {
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.ContainsRune("._-", c) {
			return c
		}
		return '-'
	}, strings.ToLower(strings.TrimSpace(queue)))
}

// Collect implements sensorstream.RoleSource: cumulative histograms, one
// resource per service.
func (r *Requests) Collect(context.Context) ([]*metricspb.ResourceMetrics, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.expire(time.Now())
	byService := map[string][]*metricspb.HistogramDataPoint{}
	now, start := uint64(time.Now().UnixNano()), uint64(r.started.UnixNano())
	for k, h := range r.series {
		sum := h.sum
		byService[k.service] = append(byService[k.service], &metricspb.HistogramDataPoint{
			Attributes: metricset.KV("http.request.method", k.method, "http.route", k.route,
				"http.response.status_code", strconv.Itoa(k.status)),
			StartTimeUnixNano: start, TimeUnixNano: now, Count: h.count, Sum: &sum,
			BucketCounts: slices.Clone(h.buckets), ExplicitBounds: durationBounds,
		})
	}
	var out []*metricspb.ResourceMetrics
	for _, service := range slices.Sorted(maps.Keys(byService)) {
		out = append(out, &metricspb.ResourceMetrics{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue(
				metricset.KV("service.name", service, "k8s.namespace.name", r.namespace))},
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Scope: &commonpb.InstrumentationScope{Name: "triage-agent"},
				Metrics: []*metricspb.Metric{{Name: "http.server.request.duration", Unit: "s",
					Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
						AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
						DataPoints:             byService[service],
					}}}},
			}},
		})
	}
	return out, nil
}
