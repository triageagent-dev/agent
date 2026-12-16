# ADR-0024: Host hardware health, and host mode on Windows and macOS

- **Status:** Accepted. Implemented 2026-12-16 on branch `feat/windows-host`.
  Run on one Mac; **not yet run on Windows or Linux** (`## Acceptance`).
- **Date:** 2026-12-16
- **Deciders:** Denis (Principal SRE)
- **Related:** ADR-0018 (Linux host mode), ADR-0010 (USE metrics), ADR-0005
  (push mode)

## Context

A laptop fails slowly before it fails: disk wear and errors, a battery that
holds less each month, a volume filling up, hardware error reports, crashes.
We want the agent to read this on the computer, prepare it there, and send it
for reasoning about what will go wrong next, on Windows, Linux and macOS. It
runs in the background and must cost as little as it can.

The core's predictor looks 30 minutes ahead from patterns of past issues. It
cannot say that a disk reaches its rated wear in ten weeks.

## Decision

`--mode=host` runs on all three. No new mode, no protocol change, no core
change. One program in the background: a Windows service, a systemd service,
a launchd daemon. Not a container: a container sees only itself.

| | Linux | Windows | macOS |
|---|---|---|---|
| services | systemd units | Win32 services | daemons in `/Library/LaunchDaemons` |
| USE | unit cgroup | the service's process | the daemon's process (`ps`) |
| LOG, RED, topology | journald, OBI | none | none |
| default namespace | `host` | the computer's name | the computer's name |
| disks | NVMe health log | NVMe health log, else failure prediction | `diskutil` |
| volumes | ext, XFS, Btrfs, F2FS, ZFS | fixed drives | the data volume |
| battery | `/sys/class/power_supply` | battery IOCTL | `ioreg` |
| temperature | thermal zones | disks only | disk only |
| faults | journal | event log (`wevtapi`) | diagnostic report names |

### Cost

Windows asks the system directly: no program is started and no script runs.
Linux starts `journalctl`, macOS `diskutil`, `ioreg` and `launchctl`, all
small. Hardware is read every 15 minutes, services every minute. On Windows
the process runs below normal priority on two processors at most; on macOS
launchd treats it as background work.

### Findings

The agent keeps one value per series per day, for 180 days, on the computer.
The components (`disk0`, `volume-c`, `battery`, `memory`, `cpu`, `gpu`,
`system`) are virtual apps. A finding is a `k8s_event` Warning on its
component, sent when it is new or worse; a reading that still holds is
repeated daily, a finding counted from events is not.

**The trend is computed on the computer.** A straight line over the last 90
days, used only with at least seven days and R squared of 0.6 or more. The
message carries the numbers and the estimate, so the core's model reasons
over a conclusion with its evidence, not over raw samples.

### What leaves the computer

The findings' own messages: numbers, the disk model, drive letters or mount
points, service names and crashed program names. Event message text, report
contents and paths are not read into a message.

## Consequences

- The core needs no change to receive a finding. Whether a host warning opens
  an issue, and how the core's model uses it, is not yet verified.
- Delivery has no acknowledgement. A finding counts as delivered once its
  connection has lasted three minutes, else it is sent again, so it can
  arrive twice.
- Estimates need a week of history. A new install reports only what is wrong
  now.
- On Linux the packaged unit does not grant `CAP_SYS_ADMIN`, so NVMe wear is
  not read. An operator who wants it adds the capability in a drop-in; it is
  close to full root, so it is not the default. SATA health is not read.
- On Windows a service has no memory limit, so the core's memory pressure
  signal never fires there. CPU against the service's own baseline does.
- The service runs as LocalSystem or root: disks and the battery need it.
- The local page (`--ui-listen`) has no sign-in: any user of the computer can
  read it. It is off in an install joined to a core.
- A virtual machine reports no real disk wear or battery.
  `--host-health-file` feeds a saved reading instead, marked as simulated.
- The binary carries the Kubernetes client it does not use on a host
  (about 55 MB on disk). Splitting it out of the push transport is the next
  step for size.

## Name

On Windows and macOS the program, its service and its folders are
`triage-spot`: the agent of a host is the infra spot. The repository, the
chart, the images and the Linux packages keep `triage-agent`; the packages
have shipped and a rename would break upgrades.

## Not decided here

- A long-range pass in the core that correlates hardware trends with software
  symptoms across days.
- Windows and macOS as event sources on the Connectors screen.
- Signed installers and binaries.

## Acceptance

On each system: `--mode=host --host-health-check`, then an install without a
core (the local page lists services and components), then one joined to a
core: a finding made with `--host-health-file` reaches the workspace; record
whether it opens an issue. Restart and sleep the computer once. Disks and
battery need real hardware.
