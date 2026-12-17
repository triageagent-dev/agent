# Host hardware health (Windows, Linux, macOS)

Status: implemented 2026-12-16 on branch `feat/windows-host`, ADR-0024.
Read and run on one Mac (no root, so no system daemons were listed).

## Open

- [ ] Windows: confirm the event subscription and the web trace on a real
      machine; neither has run. Check that the events of one request share an
      activity id, and that classic event sources carry a process id.
- [ ] Requests of servers outside HTTP.sys (Kestrel, Node, Java).
- [ ] Follow log files an app writes itself.
- [ ] Windows: run the acceptance steps. The API calls (event log, drives,
      NVMe log, battery, service manager) have not run on Windows; the
      `windows` CI job runs most of them once the branch is pushed. Disk and
      battery need a real laptop.
- [ ] Linux: run `--host-health-check` on a real host.
- [ ] macOS: run `install.sh` and check the daemons are listed as root.
- [ ] See what the core does with a host warning: issue, memory, room message.
- [ ] Size: keep the Kubernetes client out of the host binary.
- [ ] Core: a long-range pass over the findings and software symptoms.
- [ ] UI: Windows and macOS on the Connectors screen.
- [ ] Signed installers.
