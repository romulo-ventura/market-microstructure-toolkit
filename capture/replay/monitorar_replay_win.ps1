[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [datetime]$Data,
    [string]$Instrumento = 'WINV26',
    [double]$DuracaoSegundos = 0,
    [double]$IntervaloSegundos = 0.5,
    [string]$ProcessName = 'profitchart',
    [string]$OutputDirectory = (Join-Path $PSScriptRoot '..\..\memory_captures')
)

$ErrorActionPreference = 'Stop'
$monitor = Join-Path $PSScriptRoot 'monitor_profit_replay_trades.py'
$processes = @(Get-Process -Name $ProcessName -ErrorAction Stop)
if ($processes.Count -ne 1) {
    throw "Esperava um processo '$ProcessName', mas encontrei $($processes.Count)."
}
$pythonCandidates = @()
if ($env:VIRTUAL_ENV) {
    $pythonCandidates += Join-Path $env:VIRTUAL_ENV 'Scripts\python.exe'
}
$pythonCommand = Get-Command python.exe -ErrorAction SilentlyContinue
if ($pythonCommand) {
    $pythonCandidates += $pythonCommand.Source
}
$userProfileDirectory = [Environment]::GetFolderPath('UserProfile')
$pythonCandidates += Join-Path $userProfileDirectory '.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe'
$python = $pythonCandidates | Where-Object { Test-Path -LiteralPath $_ } | Select-Object -First 1
if (-not $python) {
    throw 'Python nao encontrado. Instale Python 3.11+ 64 bits e as dependencias do projeto.'
}

$null = New-Item -ItemType Directory -Path $OutputDirectory -Force
$resolvedOutput = (Resolve-Path -LiteralPath $OutputDirectory).Path
$dateText = $Data.ToString('yyyy-MM-dd')
$dateFile = $Data.ToString('yyyyMMdd')
$captureTime = Get-Date -Format 'yyyyMMdd_HHmmss'
$safeInstrument = $Instrumento -replace '[^A-Za-z0-9_-]', '_'
$output = Join-Path $resolvedOutput "${safeInstrument}_replay_${dateFile}_${captureTime}_continuous.trd"

Write-Host "Profit PID: $($processes[0].Id)"
Write-Host "Data: $dateText"
Write-Host "Instrumento: $Instrumento"
Write-Host "Polling: $IntervaloSegundos segundo(s)"
Write-Host "Duracao: $(if ($DuracaoSegundos -gt 0) { "$DuracaoSegundos segundos" } else { 'ate Ctrl+C' })"
Write-Host "Saida: $output"
Write-Host ''

$arguments = @(
    $monitor,
    '--pid', [string]$processes[0].Id,
    '--date', $dateText,
    '--instrument', $Instrumento,
    '--output', $output,
    '--poll-seconds', [string]$IntervaloSegundos,
    '--candidate-tail', '0',
    '--duration-seconds', [string]$DuracaoSegundos
)
& $python @arguments

if ($LASTEXITCODE -ne 0) {
    throw "Monitor encerrado com codigo $LASTEXITCODE."
}
