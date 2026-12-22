# Triage agent

Per-cluster (or per-host) Go controller that pushes application state, events and
eBPF metrics to the **core** (never "the hub") over an outbound WebSocket.
Architecture: `docs/agent-notes.md`.

## Rules

- The only remote is `origin` (`triageagent-dev/agent`). Do not add a remote or push without being asked.
- Before commit: `make fmt`, `make vet`, `make lint`, `make test`.
- Container images with ko only; no Dockerfile.
- `push/protocol.go` mirrors the core's `internal/remoteagent/protocol.go`: keep in sync.
- Files importing OBI carry the `obi` build tag.

## Memory: X-Ray

X-Ray (MCP) is the memory. Before answering or changing unread code, use `recall`
(past decisions), `search_graph` and `search_graph_docs` with `map: "agent"`.
After editing a file, call `update_code_graph`. Save lessons with `remember`,
not in this file. Without X-Ray, say so and read the files.
