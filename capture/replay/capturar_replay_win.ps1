[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [datetime]$Data,
    [string]$Instrumento = 'WINV26',
    [string]$ProcessName = 'profitchart',
    [string]$OutputDirectory = (Join-Path $PSScriptRoot '..\..\memory_captures')
)

$ErrorActionPreference = 'Stop'
$extractor = Join-Path $PSScriptRoot 'capture_profit_replay_trades_live.py'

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
if (-not (Test-Path -LiteralPath $extractor)) {
    throw "Extrator nao encontrado: $extractor"
}

$processes = @(Get-Process -Name $ProcessName -ErrorAction Stop)
if ($processes.Count -ne 1) {
    throw "Esperava exatamente um processo '$ProcessName', mas encontrei $($processes.Count)."
}

$target = $processes[0]
$null = New-Item -ItemType Directory -Path $OutputDirectory -Force
$resolvedOutput = (Resolve-Path -LiteralPath $OutputDirectory).Path
$dateText = $Data.ToString('yyyy-MM-dd')
$dateFile = $Data.ToString('yyyyMMdd')
$captureTime = Get-Date -Format 'yyyyMMdd_HHmmss'
$safeInstrument = $Instrumento -replace '[^A-Za-z0-9_-]', '_'
$output = Join-Path $resolvedOutput "${safeInstrument}_replay_${dateFile}_${captureTime}_memory.trd"

Write-Host "Profit PID: $($target.Id)"
Write-Host "Data do Replay: $dateText"
Write-Host "Instrumento: $Instrumento"
Write-Host 'Mantenha o Replay pausado ate o termino da leitura.'
Write-Host "Saida: $output"
Write-Host ''

& $python $extractor --pid $target.Id --date $dateText --instrument $Instrumento --output $output
if ($LASTEXITCODE -ne 0) {
    throw "A captura terminou com codigo $LASTEXITCODE. Confirme a data e se o Replay esta carregado e pausado."
}

Write-Host ''
Write-Host 'CAPTURA VALIDADA' -ForegroundColor Green
Get-Item -LiteralPath $output |
    Select-Object FullName, Length, LastWriteTime |
    Format-List
