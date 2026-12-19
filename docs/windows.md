# Triage spot on Windows

For Windows 10, 11 and Server 2019 or later. Run everything in an **elevated**
PowerShell, in the folder of the unzipped kit.

The kit is built with `make windows-kit`: `dist/triage-spot-windows-amd64.zip`
for Intel and AMD, `-arm64.zip` for ARM.

## 1. See what the agent can read (sends nothing)

```powershell
.\triage-spot.exe --mode=host --host-health-check | Out-File -Encoding utf8 check.json
notepad check.json
```

`services` is what it will watch, `reading` what it read, `findings` what is
wrong now. `reading.errors` names what it could not read; a computer without
a battery or a temperature sensor lists those.

## 2. Run it on its own

```powershell
powershell -ExecutionPolicy Bypass -File install.ps1
```

Open http://127.0.0.1:8088 and look for the services and the components
(`system`, `memory`, `cpu`, `gpu`, `disk0`, `volume-c`, `battery`).

It is one background service with no window. It reads the hardware every 15
minutes through Windows' own calls and starts no other program.

The log is `C:\ProgramData\triage-spot\agent.log`.

## 3. Try the warnings on a healthy computer

```powershell
Copy-Item sample-failing.json C:\ProgramData\triage-spot\
.\triage-spot.exe --mode=host --ui-listen=127.0.0.1:8089 --host-health-file=C:\ProgramData\triage-spot\sample-failing.json
```

This runs in the window beside the service; stop it with Ctrl+C. Its page on
port 8089 shows the warnings, each starting with `(simulated)`.

## 4. Join it to a core

In the workspace, make a new **host** key. The core shows a Linux command;
take its five values:

```powershell
powershell -ExecutionPolicy Bypass -File install.ps1 -Core <core-host> `
  -Ca SHA256:<fingerprint> -Tenant <tenant-id> -Name <name> -Key tak_<id>_<secret>
```

`-Name` is the name the key was made for. The local page is off here; add
`-Ui 127.0.0.1:8088` to keep it (it has no sign-in).

To send simulated warnings to the core once, stop the service and run the
same settings in the window with the sample:

```powershell
Stop-Service triage-spot
& "$env:ProgramFiles\triage-spot\triage-spot.exe" --mode=host `
  --triage-endpoint=wss://<core-host>/events/ws --target-tenant=<tenant-id> `
  --join-ca-fingerprint=SHA256:<fingerprint> --cluster-name=<name> `
  --host-health-file=C:\ProgramData\triage-spot\sample-failing.json
# Ctrl+C when done, then:
Start-Service triage-spot
```

## Choosing what is watched

**Nothing is watched until you mark it.** Without marks the spot reports the
hardware and the system's own faults only. The mark is the annotation
Kubernetes workloads carry, `triageagent.dev/triage`, kept in the registry.
It takes effect within a minute, without a restart.

```powershell
# a Windows service
reg add "HKLM\SYSTEM\CurrentControlSet\Services\MSSQLSERVER" /v triageagent.dev/triage /t REG_SZ /d true /f

# a program, or an IIS application pool
reg add "HKLM\SOFTWARE\triageagent.dev\Apps\DefaultAppPool" /v triageagent.dev/triage /t REG_SZ /d true /f
```

Name a program with its ending, such as `editor.exe`. `false` never watches it.

Windows does not always write an app's name on its log entries. The spot
matches the entry's source by name, then by the process that wrote it. Where
neither fits, or the app has a log of its own, name the sources or logs
beside the mark, with commas between them:

```powershell
# the print spooler writes to a log of its own
reg add "HKLM\SYSTEM\CurrentControlSet\Services\Spooler" /v triageagent.dev/triage /t REG_SZ /d true /f
reg add "HKLM\SYSTEM\CurrentControlSet\Services\Spooler" /v triageagent.dev/logs /t REG_SZ /d "Microsoft-Windows-PrintService/Admin" /f
```

For a fleet, push the same values with Group Policy
or Intune. `--host-units` with patterns (`mssql*,spooler`) watches services
without marking them.

For a watched app the spot sends:

| What | For | When |
|---|---|---|
| up or failed, CPU | services | every minute |
| each error in the event log | services and programs | as it is written |
| each web request answered 500 or above | what answers through Windows' HTTP server, such as IIS | as it happens |
| warning counts | services and programs | every minute, when an app logs 10 or more |
| error rate and latency of web requests | as above | every minute, when they leave the normal range |

The same error again is sent as one with its number, after 5 minutes, then
10, up to an hour. All apps together send at most 20 at once and one a minute
after that; the rest wait. Requests that go well are counted on the computer
and not sent.

Paths are cut to their file names. Account names are masked where the spot
can tell them: `DOMAIN\name`, this computer's own accounts, and values Windows
labels as a user. A name an app writes bare into its own message, such as a
database login, can still be sent.

While something is marked, a request pool that is not is named once in the
log, so you can mark it. Logs an app writes to its own files are not followed.

## Sending less

With `-Telemetry critical` the spot keeps the counting on the computer and
sends only what a prognosis is made from:

```powershell
powershell -ExecutionPolicy Bypass -File install.ps1 -Telemetry critical -Core ...
```

| | `full` (default) | `critical` |
|---|---|---|
| hardware findings and forecasts | at once | at once |
| crash of a marked app, failed service | at once | at once |
| one error, one failed web request | at once | counted per day on the computer |
| an app with 10 or more errors today, and 3 times its usual day | – | one finding, again when it doubles |
| log, request and CPU metrics | every minute, past a threshold | not sent |
| the spot's own state | every minute | every 15 minutes |
| the result of each health check | every 15 minutes | every 15 minutes |

The computer is then one thing in the core, under its `-Name`, not a list of
disks and services: the parts and the marked apps are its components, and its
maker and model, processor, memory and Windows version are its description.
No serial number is read.

Each health check is sent, also one that found nothing: `health-check` is a
component of the computer (with `full`, an app of its own) with the time of the
check and the number of findings. While a finding is serious it is not ready,
so the computer is degraded in the core, which opens an issue and resolves it
when the finding is gone. Serious are:

- a disk the system reports as failing, and a volume with less than 5 GB
  free or one whose own trend takes it there within 7 days, for as long as
  that is so (a percentage alone is never a finding: 3% of a large disk is
  many gigabytes);
- system crashes, fatal hardware errors, file system corruption, 3 or more
  disk errors and 3 or more crashes of one service in 7 days (a service that
  Windows ends while it shuts down or restarts is not a crash), until 24 hours
  after the last one.

Everything else, such as an app with many errors, is a warning only.

The usual day is the middle one of the last 14. A finding from counts comes
with the next hardware reading, so within 15 minutes. On a computer already
joined, run `install.ps1` again with the same values and no `-Key`.

## Remove

```powershell
powershell -ExecutionPolicy Bypass -File uninstall.ps1 -Purge
```

`-Purge` also removes the agent's identity, its history and the log.

## If something fails

Send `check.json` and `agent.log`. `check.json` lists the computer's service
names; read it before sharing it.
