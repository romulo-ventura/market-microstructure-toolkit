[CmdletBinding()]
param(
    [string]$ProcessName = 'profitchart',
    [string]$OutputDirectory = (Join-Path $PSScriptRoot '..\..\memory_captures'),
    [switch]$OpenOutputDirectory
)

$ErrorActionPreference = 'Stop'

function Test-IsAdministrator {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = [Security.Principal.WindowsPrincipal]::new($identity)
    return $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

try {
    $processes = @(Get-Process -Name $ProcessName -ErrorAction Stop)
    if ($processes.Count -ne 1) {
        $details = $processes |
            Select-Object Id, ProcessName, StartTime, WorkingSet64 |
            Format-Table -AutoSize |
            Out-String
        throw "Foram encontrados $($processes.Count) processos '$ProcessName'. Feche as instancias extras ou informe um nome unico.`n$details"
    }

    $target = $processes[0]
    $null = New-Item -ItemType Directory -Path $OutputDirectory -Force
    $resolvedOutput = (Resolve-Path -LiteralPath $OutputDirectory).Path
    $timestamp = Get-Date -Format 'yyyyMMdd_HHmmss'
    $dumpPath = Join-Path $resolvedOutput "profit_replay_pid$($target.Id)_$timestamp.dmp"
    $rundll32 = Join-Path $env:SystemRoot 'System32\rundll32.exe'
    $comsvcs = Join-Path $env:SystemRoot 'System32\comsvcs.dll'

    Write-Host "Processo: $($target.ProcessName) (PID $($target.Id))"
    Write-Host ("Memoria privada: {0:N1} MiB" -f ($target.PrivateMemorySize64 / 1MB))
    Write-Host "Replay deve permanecer pausado durante a captura."
    Write-Host "Destino: $dumpPath"
    Write-Host "Administrador: $(Test-IsAdministrator)"

    $arguments = @("$comsvcs, MiniDump", [string]$target.Id, $dumpPath, 'full')
    $capture = Start-Process -FilePath $rundll32 -ArgumentList $arguments -Wait -PassThru -NoNewWindow

    if ($capture.ExitCode -ne 0 -or -not (Test-Path -LiteralPath $dumpPath)) {
        throw "A captura falhou (codigo $($capture.ExitCode)). Execute este script em PowerShell como administrador."
    }

    $dump = Get-Item -LiteralPath $dumpPath
    if ($dump.Length -lt 1MB) {
        throw "O arquivo foi criado, mas e pequeno demais para um dump completo: $($dump.Length) bytes."
    }

    Write-Host ''
    Write-Host 'CAPTURA CONCLUIDA' -ForegroundColor Green
    Write-Host ("Tamanho: {0:N1} MiB" -f ($dump.Length / 1MB))
    Write-Host "Arquivo: $($dump.FullName)"
    Write-Output $dump.FullName

    if ($OpenOutputDirectory) {
        Start-Process explorer.exe -ArgumentList @('/select,', $dump.FullName)
    }
}
catch {
    Write-Error $_
    exit 1
}
