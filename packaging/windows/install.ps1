# Install the Triage spot on a Windows computer as a service.
#
# Joined to a core, with the values the core shows for a new host key:
#   powershell -ExecutionPolicy Bypass -File install.ps1 -Core <core-host> `
#     -Ca SHA256:<fingerprint> -Tenant <tenant-id> -Name <name> -Key tak_<id>_<secret>
#
# A laptop of a fleet reports over OTLP to a receiver instead, with the client
# certificate it was issued (no key, no connection held to the core):
#   powershell -ExecutionPolicy Bypass -File install.ps1 -Otlp <host:port> -Token <token> [-Name <name>]
# The same command installs every laptop: it carries the fleet's token, and the
# laptop gets its own certificate from the receiver. Or, with a certificate
# issued for this laptop: -Otlp <host:port> -Cert <file> -CertKey <file>
#
# On its own, to try it, with a local page at http://127.0.0.1:8088 :
#   powershell -ExecutionPolicy Bypass -File install.ps1
#
# Run it in an elevated PowerShell.
#Requires -RunAsAdministrator
param(
  [string]$Core,
  [string]$Ca,
  [string]$Tenant,
  [string]$Name,
  [string]$Key,
  # OTLP receiver (host:port) and this computer's client certificate files.
  [string]$Otlp,
  [string]$Cert,
  [string]$CertKey,
  [string]$Token,
  # What is sent: full, or critical for only what a prognosis is made from.
  [ValidateSet('', 'full', 'critical')][string]$Telemetry = '',
  # Address of the local page; empty turns it off. It has no sign-in.
  [string]$Ui,
  [string]$Binary = (Join-Path $PSScriptRoot 'triage-spot.exe')
)
$ErrorActionPreference = 'Stop'

$service = 'triage-spot'
$programs = Join-Path $env:ProgramFiles $service
$data = Join-Path $env:ProgramData $service
$join = Join-Path $data 'join'
$exe = Join-Path $programs 'triage-spot.exe'

if (-not (Test-Path $Binary)) { throw "no agent binary at $Binary" }
if ($Otlp) {
  if ($Core -or $Key) { throw '-Otlp replaces -Core and -Key' }
  if (-not $Token -and (-not $Cert -or -not $CertKey -or -not (Test-Path $Cert) -or -not (Test-Path $CertKey))) {
    throw '-Otlp needs -Token, or -Cert and -CertKey, the files of this computer''s client certificate'
  }
  if ($Otlp -notlike '*:*') { throw '-Otlp is <host>:<port>' }
  # Over OTLP a computer reports its parts, which is what critical sends.
  if ($Telemetry -and $Telemetry -ne 'critical') { throw '-Otlp sends critical telemetry only' }
  $Telemetry = 'critical'
}
if (-not $Telemetry) { $Telemetry = 'full' }
if ($Otlp) {
} elseif ($Core) {
  if (-not $Ca -or -not $Tenant -or -not $Name) { throw '-Core needs -Ca, -Tenant and -Name' }
  if ($Ca -notlike 'SHA256:*') { throw '-Ca must be SHA256:<hex>' }
  if ($Key -and $Key -notlike 'tak_*_*') { throw '-Key must be an agent key (tak_...)' }
} elseif (-not $PSBoundParameters.ContainsKey('Ui')) {
  $Ui = '127.0.0.1:8088'
}

if (Get-Service -Name $service -ErrorAction SilentlyContinue) {
  Stop-Service -Name $service -Force -ErrorAction SilentlyContinue
  & sc.exe delete $service | Out-Null
  for ($i = 0; $i -lt 30 -and (Get-Service -Name $service -ErrorAction SilentlyContinue); $i++) { Start-Sleep -Seconds 1 }
}

New-Item -ItemType Directory -Force -Path $programs, $join | Out-Null
Copy-Item -Force -Path $Binary -Destination $exe

# The data folder holds the agent's private key: administrators and the
# system only. SIDs, so this works in every language of Windows.
& icacls.exe $data /setowner '*S-1-5-32-544' /T /Q | Out-Null
& icacls.exe $data /inheritance:r /grant:r '*S-1-5-18:(OI)(CI)F' '*S-1-5-32-544:(OI)(CI)F' /Q | Out-Null
if ($LASTEXITCODE -ne 0) { throw "could not protect $data" }

if ($Otlp) {
  $otlpDir = Join-Path $data 'otlp'
  New-Item -ItemType Directory -Force -Path $otlpDir | Out-Null
  if ($Token) {
    Remove-Item -Force -ErrorAction SilentlyContinue (Join-Path $otlpDir 'tls.crt'), (Join-Path $otlpDir 'tls.key')
    [IO.File]::WriteAllText((Join-Path $otlpDir 'fleet.token'), "$Token`n")
  } else {
    Copy-Item -Force -Path $Cert -Destination (Join-Path $otlpDir 'tls.crt')
    Copy-Item -Force -Path $CertKey -Destination (Join-Path $otlpDir 'tls.key')
  }
  Remove-Item -Force -ErrorAction SilentlyContinue (Join-Path $join 'enroll.key')
}
if ($Key) { [IO.File]::WriteAllText((Join-Path $join 'enroll.key'), "$Key`n") }

$arguments = @('--mode=host', "--log-file=`"$(Join-Path $data 'agent.log')`"", '--use-metrics-enabled',
  '--log-metrics-enabled', '--red-metrics-enabled', "--host-telemetry=$Telemetry")
if ($Core) {
  $arguments += "--triage-endpoint=wss://$Core/events/ws", "--target-tenant=$Tenant",
    "--join-ca-fingerprint=$Ca", "--cluster-name=$Name", "--join-state-dir=`"$join`""
}
if ($Otlp) {
  $arguments += "--export-otlp-endpoint=$Otlp", "--export-otlp-cert-file=`"$(Join-Path $otlpDir 'tls.crt')`"",
    "--export-otlp-key-file=`"$(Join-Path $otlpDir 'tls.key')`"", "--join-state-dir=`"$join`""
  if ($Token) { $arguments += "--export-otlp-token-file=`"$(Join-Path $otlpDir 'fleet.token')`"" }
  if ($Name) { $arguments += "--cluster-name=$Name" }
}
if ($Ui) { $arguments += "--ui-listen=$Ui" }

New-Service -Name $service -DisplayName 'Triage spot' -StartupType Automatic `
  -Description 'Watches this computer''s services and hardware for Triage.' `
  -BinaryPathName "`"$exe`" $($arguments -join ' ')" | Out-Null
& sc.exe failure $service reset= 86400 actions= restart/5000/restart/30000/restart/60000 | Out-Null
& sc.exe failureflag $service 1 | Out-Null
Start-Service -Name $service

Write-Host "triage-spot is installed and started. Log: $(Join-Path $data 'agent.log')"
if ($Ui) { Write-Host "Local page: http://$Ui" }
