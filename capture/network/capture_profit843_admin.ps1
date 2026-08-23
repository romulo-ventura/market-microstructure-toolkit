#Requires -Version 5.1

<#
.SYNOPSIS
Captura, com PktMon, o fluxo TCP de um processo para uma porta remota.

.DESCRIPTION
Localiza a conexão TCP estabelecida do processo, cria um filtro restrito ao IP
remoto e à porta informada, captura somente nas interfaces de rede e converte
o ETL para PCAPNG. O script precisa ser executado em PowerShell elevado.

O PktMon não filtra por PID. O PID é usado para descobrir a conexão; o filtro
efetivo combina IP remoto, protocolo TCP e porta. Se houver mais de uma conexão
para a mesma combinação IP/porta, todas serão capturadas.

.PARAMETER ProcessId
PID do ProfitChart. Use 0 para autodetectar uma única instância de
profitchart.exe. Padrão: 0.

.PARAMETER Port
Porta TCP remota. Padrão: 843.

.PARAMETER DurationSeconds
Duração da captura. Use 0 para encerrar manualmente pressionando Enter.
Padrão: 60 segundos.

.PARAMETER OutputDirectory
Pasta onde serão gravados ETL, PCAPNG e JSON de metadados.

.PARAMETER PacketSize
Quantidade máxima de bytes registrada por pacote. Use 0 para payload completo.
Padrão: 0.

.PARAMETER MaxFileSizeMB
Limite circular do ETL em megabytes. Padrão: 256.

.EXAMPLE
& .\capture\network\capture_profit843_admin.ps1

.EXAMPLE
& .\capture\network\capture_profit843_admin.ps1 -ProcessId 5260 -Port 843 -DurationSeconds 120

.EXAMPLE
& .\capture\network\capture_profit843_admin.ps1 -DurationSeconds 0
#>

[CmdletBinding()]
param(
    [ValidateRange(0, 2147483647)]
    [int]$ProcessId = 0,

    [ValidateRange(1, 65535)]
    [int]$Port = 843,

    [ValidateRange(0, 86400)]
    [int]$DurationSeconds = 60,

    [string]$OutputDirectory = (
        Join-Path $PSScriptRoot "..\..\network_captures"
    ),

    [ValidateRange(0, 65535)]
    [int]$PacketSize = 0,

    [ValidateRange(16, 4096)]
    [int]$MaxFileSizeMB = 256
)

$ErrorActionPreference = "Stop"
$captureStarted = $false
$captureStart = $null
$captureEnd = $null
$bootstrapLog = Join-Path $PSScriptRoot "capture_profit843_bootstrap.log"

trap {
    $errorDetails = ($_ | Out-String)
    Add-Content -LiteralPath $bootstrapLog -Encoding UTF8 -Value (
        "[{0}] ERRO: {1}" -f (Get-Date).ToString("o"), $errorDetails
    )
    Write-Host ""
    Write-Host "ERRO DURANTE A CAPTURA" -ForegroundColor Red
    Write-Host $_.Exception.Message -ForegroundColor Red
    Write-Host ""
    Write-Host "Detalhes:" -ForegroundColor Yellow
    Write-Host ($_ | Out-String)
    Read-Host "Pressione Enter para fechar esta janela" | Out-Null
    exit 1
}

function Test-IsAdministrator {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = [Security.Principal.WindowsPrincipal]$identity
    return $principal.IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator
    )
}

function Invoke-PktMon {
    param(
        [Parameter(Mandatory)]
        [string[]]$Arguments,

        [switch]$IgnoreExitCode
    )

    $output = & pktmon @Arguments 2>&1
    $exitCode = $LASTEXITCODE

    if ($output) {
        $output | ForEach-Object { Write-Host $_ }
    }

    if (-not $IgnoreExitCode -and $exitCode -ne 0) {
        throw "PktMon falhou (código $exitCode): pktmon $($Arguments -join ' ')"
    }

    return $exitCode
}

Add-Content -LiteralPath $bootstrapLog -Encoding UTF8 -Value (
    "[{0}] Início. PID={1}; Port={2}; Admin={3}; PowerShell={4}" -f (
        (Get-Date).ToString("o"),
        $ProcessId,
        $Port,
        (Test-IsAdministrator),
        $PSVersionTable.PSVersion
    )
)

if (-not (Test-IsAdministrator)) {
    Write-Host "Solicitando privilégios administrativos..."

    $escapedScript = $PSCommandPath.Replace("'", "''")
    $escapedOutput = $OutputDirectory.Replace("'", "''")
    $childCommand = (
        "& '{0}' -ProcessId {1} -Port {2} -DurationSeconds {3} " +
        "-OutputDirectory '{4}' -PacketSize {5} -MaxFileSizeMB {6}"
    ) -f $escapedScript, $ProcessId, $Port, $DurationSeconds, $escapedOutput,
        $PacketSize, $MaxFileSizeMB
    $encodedCommand = [Convert]::ToBase64String(
        [Text.Encoding]::Unicode.GetBytes($childCommand)
    )

    $elevatedProcess = Start-Process `
        -FilePath "powershell.exe" `
        -Verb RunAs `
        -ArgumentList @(
            "-NoLogo",
            "-NoExit",
            "-NoProfile",
            "-ExecutionPolicy", "Bypass",
            "-EncodedCommand", $encodedCommand
        ) `
        -PassThru

    Add-Content -LiteralPath $bootstrapLog -Encoding UTF8 -Value (
        "[{0}] Processo elevado solicitado. ChildPID={1}; Command={2}" -f (
            (Get-Date).ToString("o"),
            $elevatedProcess.Id,
            $childCommand
        )
    )
    Write-Host "Janela administrativa solicitada. Aceite o UAC e use a nova janela."
    Read-Host "Esta janela ficará aberta. Pressione Enter somente depois de verificar a janela administrativa" | Out-Null
    exit 0
}

if (-not (Get-Command pktmon.exe -ErrorAction SilentlyContinue)) {
    throw "PktMon não foi encontrado nesta instalação do Windows."
}

if ($ProcessId -eq 0) {
    $profitProcesses = @(Get-Process -Name 'profitchart' -ErrorAction Stop)
    if ($profitProcesses.Count -ne 1) {
        throw "Esperava um processo profitchart, mas encontrei $($profitProcesses.Count)."
    }
    $ProcessId = $profitProcesses[0].Id
}

$process = Get-Process -Id $ProcessId -ErrorAction Stop
$processInfo = Get-CimInstance Win32_Process -Filter "ProcessId=$ProcessId"

$connections = @(
    Get-NetTCPConnection -OwningProcess $ProcessId -ErrorAction Stop |
        Where-Object {
            $_.RemotePort -eq $Port -and
            [string]$_.State -eq "Established"
        }
)

if ($connections.Count -eq 0) {
    throw (
        "O PID $ProcessId não possui conexão TCP estabelecida para a porta $Port. " +
        "Abra o ProfitChart e confirme o PID antes de tentar novamente."
    )
}

$remoteAddresses = @(
    $connections.RemoteAddress |
        Where-Object { $_ -and $_ -notin @("0.0.0.0", "::") } |
        Sort-Object -Unique
)

if ($remoteAddresses.Count -ne 1) {
    throw (
        "Foram encontrados $($remoteAddresses.Count) IPs remotos para a porta ${Port}: " +
        "$($remoteAddresses -join ', '). Execute uma captura separada para cada IP."
    )
}

$remoteAddress = $remoteAddresses[0]
$localEndpoints = @(
    $connections | ForEach-Object {
        "$($_.LocalAddress):$($_.LocalPort)"
    }
)

New-Item -ItemType Directory -Path $OutputDirectory -Force | Out-Null
$resolvedOutput = (Resolve-Path -LiteralPath $OutputDirectory).Path
$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$baseName = "profit_pid${ProcessId}_port${Port}_${stamp}"
$etlPath = Join-Path $resolvedOutput "$baseName.etl"
$pcapPath = Join-Path $resolvedOutput "$baseName.pcapng"
$metadataPath = Join-Path $resolvedOutput "$baseName.metadata.json"

Write-Host ""
Write-Host "Processo : $($process.ProcessName) (PID $ProcessId)"
Write-Host "Executável: $($processInfo.ExecutablePath)"
Write-Host "Conexão  : $($localEndpoints -join ', ') -> ${remoteAddress}:$Port"
Write-Host "Duração  : $(if ($DurationSeconds -eq 0) { 'manual' } else { "$DurationSeconds s" })"
Write-Host "ETL      : $etlPath"
Write-Host "PCAPNG   : $pcapPath"
Write-Host ""
Write-Warning (
    "O PktMon permite apenas remover todos os filtros de uma vez. " +
    "A continuação interromperá uma captura PktMon existente e removerá seus filtros."
)

Write-Host "Estado atual do PktMon:"
Invoke-PktMon -Arguments @("status") -IgnoreExitCode | Out-Null
Write-Host "Filtros atuais:"
Invoke-PktMon -Arguments @("filter", "list") -IgnoreExitCode | Out-Null

$confirmation = Read-Host "Digite CAPTURAR para continuar"
if ($confirmation -cne "CAPTURAR") {
    Write-Host "Operação cancelada; nenhuma captura foi iniciada."
    exit 0
}

try {
    Invoke-PktMon -Arguments @("stop") -IgnoreExitCode | Out-Null
    Invoke-PktMon -Arguments @("filter", "remove") -IgnoreExitCode | Out-Null

    Invoke-PktMon -Arguments @(
        "filter", "add", "ProfitPort$Port",
        "-i", $remoteAddress,
        "-t", "TCP",
        "-p", "$Port"
    ) | Out-Null

    Invoke-PktMon -Arguments @(
        "start",
        "--capture",
        "--comp", "nics",
        "--pkt-size", "$PacketSize",
        "--file-name", $etlPath,
        "--file-size", "$MaxFileSizeMB",
        "--log-mode", "circular"
    ) | Out-Null

    $captureStarted = $true
    $captureStart = Get-Date

    Write-Host ""
    Write-Host "Captura iniciada. No ProfitChart, abra ou atualize WINV26, DOM e Times & Trades."

    if ($DurationSeconds -eq 0) {
        Read-Host "Pressione Enter para encerrar a captura" | Out-Null
    }
    else {
        for ($elapsed = 0; $elapsed -lt $DurationSeconds; $elapsed++) {
            $percent = [int](100 * $elapsed / $DurationSeconds)
            Write-Progress `
                -Activity "Capturando ${remoteAddress}:$Port" `
                -Status "$elapsed de $DurationSeconds segundos" `
                -PercentComplete $percent
            Start-Sleep -Seconds 1
        }
        Write-Progress -Activity "Captura" -Completed
    }

    Write-Host "Contadores da captura:"
    Invoke-PktMon -Arguments @("counters") -IgnoreExitCode | Out-Null
}
finally {
    if ($captureStarted) {
        $captureEnd = Get-Date
        Invoke-PktMon -Arguments @("stop") -IgnoreExitCode | Out-Null
    }

    Invoke-PktMon -Arguments @("filter", "remove") -IgnoreExitCode | Out-Null
}

if (-not (Test-Path -LiteralPath $etlPath)) {
    throw "A captura terminou, mas o arquivo ETL não foi encontrado: $etlPath"
}

Invoke-PktMon -Arguments @(
    "etl2pcap", $etlPath,
    "--out", $pcapPath
) | Out-Null

if (-not (Test-Path -LiteralPath $pcapPath)) {
    throw "A conversão terminou, mas o PCAPNG não foi encontrado: $pcapPath"
}

$etlFile = Get-Item -LiteralPath $etlPath
$pcapFile = Get-Item -LiteralPath $pcapPath
$pcapHash = Get-FileHash -LiteralPath $pcapPath -Algorithm SHA256

$metadata = [ordered]@{
    generated_at = (Get-Date).ToString("o")
    process = [ordered]@{
        id = $ProcessId
        name = $process.ProcessName
        executable = $processInfo.ExecutablePath
        version = $process.FileVersion
    }
    connection = [ordered]@{
        protocol = "TCP"
        local_endpoints = $localEndpoints
        remote_address = $remoteAddress
        remote_port = $Port
    }
    capture = [ordered]@{
        started_at = if ($captureStart) { $captureStart.ToString("o") } else { $null }
        ended_at = if ($captureEnd) { $captureEnd.ToString("o") } else { $null }
        duration_seconds = if ($captureStart -and $captureEnd) {
            [math]::Round(($captureEnd - $captureStart).TotalSeconds, 3)
        }
        else {
            $null
        }
        packet_size = $PacketSize
        max_file_size_mb = $MaxFileSizeMB
        etl_path = $etlFile.FullName
        etl_bytes = $etlFile.Length
        pcapng_path = $pcapFile.FullName
        pcapng_bytes = $pcapFile.Length
        pcapng_sha256 = $pcapHash.Hash
    }
    wireshark_filter = "tcp.port == $Port && ip.addr == $remoteAddress"
}

$metadata |
    ConvertTo-Json -Depth 6 |
    Set-Content -LiteralPath $metadataPath -Encoding UTF8

Write-Host ""
Write-Host "CAPTURA CONCLUÍDA"
Write-Host "ETL      : $etlPath ($($etlFile.Length) bytes)"
Write-Host "PCAPNG   : $pcapPath ($($pcapFile.Length) bytes)"
Write-Host "Metadados: $metadataPath"
Write-Host "SHA-256  : $($pcapHash.Hash)"
Write-Host "Filtro   : tcp.port == $Port && ip.addr == $remoteAddress"
Write-Warning "O PCAPNG pode conter identificadores de sessão ou dados proprietários. Não o publique."
Write-Host ""
Read-Host "Pressione Enter para fechar esta janela" | Out-Null
