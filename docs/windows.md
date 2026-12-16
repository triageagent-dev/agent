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

## Choosing services

By default: every service that starts automatically, without a trigger. To
name them, add `--host-units` with patterns to the service's command line,
such as `--host-units=mssql*,spooler`.

## Remove

```powershell
powershell -ExecutionPolicy Bypass -File uninstall.ps1 -Purge
```

`-Purge` also removes the agent's identity, its history and the log.

## If something fails

Send `check.json` and `agent.log`. `check.json` lists the computer's service
names; read it before sharing it.
