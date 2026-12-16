# Remove the Triage spot. -Purge also removes its identity, history and log.
#Requires -RunAsAdministrator
param([switch]$Purge)
$ErrorActionPreference = 'Stop'

$service = 'triage-spot'
if (Get-Service -Name $service -ErrorAction SilentlyContinue) {
  Stop-Service -Name $service -Force -ErrorAction SilentlyContinue
  & sc.exe delete $service | Out-Null
  for ($i = 0; $i -lt 30 -and (Get-Service -Name $service -ErrorAction SilentlyContinue); $i++) { Start-Sleep -Seconds 1 }
}
$programs = Join-Path $env:ProgramFiles $service
if (Test-Path $programs) { Remove-Item -Recurse -Force $programs }
if ($Purge) {
  $data = Join-Path $env:ProgramData $service
  if (Test-Path $data) { Remove-Item -Recurse -Force $data }
}
Write-Host 'triage-spot is removed.'
