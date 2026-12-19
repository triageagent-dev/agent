// Copyright 2026 Denys Vasyliev.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/triageagent-dev/agent/fleet"
)

const (
	// computersDataKey is the key of a shard's ConfigMap that holds its
	// computers: gzip of their JSON.
	computersDataKey = "computers.json.gz"
	// computersShardLimit is the most one shard may weigh. A ConfigMap
	// holds 1 MiB with its metadata.
	computersShardLimit = 900 << 10
)

// computerStore keeps the computers in ConfigMaps of the agent's namespace,
// so they outlive every replica: a controller's state belongs in the cluster
// it runs in, not on a volume. The chart creates the ConfigMaps empty
// (<prefix>-0 .. <prefix>-<shards-1>) and lets the controller get and update
// just those; a computer is filed in one shard by its name, so a change
// rewrites one object.
type computerStore struct {
	client kubernetes.Interface
	ns     string
	prefix string
	shards int
	// written is what each shard held at the last load or save.
	written map[int][]byte
	// held says whether any shard held computers at the last load: an empty
	// store, as the chart first makes it, knows nothing of what the other
	// replicas know.
	held bool
}

func (s *computerStore) name(i int) string { return fmt.Sprintf("%s-%d", s.prefix, i) }

func (s *computerStore) shardOf(ns string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(ns))
	return int(h.Sum32() % uint32(s.shards))
}

// load reads every shard. A shard that is missing or unreadable is skipped
// and reported: the others still count.
func (s *computerStore) load(ctx context.Context) (map[string]fleet.Report, error) {
	out := map[string]fleet.Report{}
	s.written = map[int][]byte{}
	var firstErr error
	for i := range s.shards {
		cm, err := s.client.CoreV1().ConfigMaps(s.ns).Get(ctx, s.name(i), metav1.GetOptions{})
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("configmap %s/%s (the chart creates it): %w", s.ns, s.name(i), err)
			}
			continue
		}
		raw := cm.BinaryData[computersDataKey]
		if len(raw) == 0 {
			continue
		}
		s.held = true
		part, err := decodeComputers(raw)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("configmap %s/%s: %w", s.ns, s.name(i), err)
			}
			continue
		}
		if plain, err := json.Marshal(part); err == nil {
			s.written[i] = plain
		}
		for ns, r := range part {
			out[ns] = r
		}
	}
	return out, firstErr
}

// save writes the shards whose computers changed and returns how many it
// wrote.
func (s *computerStore) save(ctx context.Context, all map[string]fleet.Report) (int, error) {
	parts := make([]map[string]fleet.Report, s.shards)
	for i := range parts {
		parts[i] = map[string]fleet.Report{}
	}
	for ns, r := range all {
		parts[s.shardOf(ns)][ns] = r
	}
	wrote := 0
	var firstErr error
	for i, part := range parts {
		plain, err := json.Marshal(part) // map keys are sorted: equal content, equal bytes
		if err != nil {
			return wrote, err
		}
		if bytes.Equal(plain, s.written[i]) {
			continue
		}
		packed, err := gzipBytes(plain)
		if err != nil {
			return wrote, err
		}
		if len(packed) > computersShardLimit {
			if firstErr == nil {
				firstErr = fmt.Errorf("shard %s holds %d computers, %d bytes: more than a ConfigMap takes; raise the number of shards", s.name(i), len(part), len(packed))
			}
			continue
		}
		if err := s.put(ctx, i, packed); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		s.written[i] = plain
		wrote++
	}
	return wrote, firstErr
}

func (s *computerStore) put(ctx context.Context, i int, packed []byte) error {
	cms := s.client.CoreV1().ConfigMaps(s.ns)
	for range 3 {
		cm, err := cms.Get(ctx, s.name(i), metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("configmap %s/%s (the chart creates it): %w", s.ns, s.name(i), err)
		}
		if cm.BinaryData == nil {
			cm.BinaryData = map[string][]byte{}
		}
		cm.BinaryData[computersDataKey] = packed
		if _, err = cms.Update(ctx, cm, metav1.UpdateOptions{}); err == nil {
			return nil
		} else if !apierrors.IsConflict(err) {
			return fmt.Errorf("store computers in %s/%s: %w", s.ns, s.name(i), err)
		}
	}
	return fmt.Errorf("store computers in %s/%s: it kept changing", s.ns, s.name(i))
}

func gzipBytes(b []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(b); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeComputers(raw []byte) (map[string]fleet.Report, error) {
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	plain, err := io.ReadAll(io.LimitReader(zr, 64<<20))
	if err != nil {
		return nil, err
	}
	var out map[string]fleet.Report
	if err := json.Unmarshal(plain, &out); err != nil {
		return nil, err
	}
	return out, nil
}
