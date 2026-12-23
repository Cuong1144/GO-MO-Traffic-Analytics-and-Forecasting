#Requires -Version 7
param(
    [Parameter(Mandatory)][ValidatePattern('^e2e[1-9][0-9]{0,3}$')][string]$Run,
    [switch]$AuditOnly
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path "$PSScriptRoot\..\..\..").Path
if ($root -ne 'D:\ML\BTLBigdata' -or (Get-Location).Path -ne $root) { throw 'Run from the GO-MO project root' }
$folder = Join-Path $root "tests\runtime\lambda2_a18\$Run"
if ($AuditOnly) {
    python -B -m lambda2.p8.e2e.review $Run
    if ($LASTEXITCODE) { throw 'Audit failed' }
    return
}
$active = @(wsl.exe --list --running --quiet | ForEach-Object { ($_ -replace "\x00",'').Trim() })
if ($LASTEXITCODE -or 'GO-MO' -in $active -or 'GO-MO-P0' -notin $active) { throw 'Check clone availability and isolation' }
if ((Get-PSDrive D).Free -lt 18GB) { throw 'Insufficient space for isolated replay' }
if (-not (Test-Path -LiteralPath 'C:\Program Files\Google\Chrome\Application\chrome.exe')) { throw 'Chrome not found' }
Get-Command node,python | Out-Null
python -B -m lambda2.p8.e2e.review $Run --begin
if ($LASTEXITCODE) { throw 'Preflight failed or run already exists' }

function Start-CloneStage([string]$Step) {
    $memory = switch ($Step) { live {'1550M'} dashboard {'3200M'} default {'2400M'} }
    $cpu = if ($Step -eq 'live') { '85%' } else { '155%' }
    $limit = if ($Step -eq 'live') { 1980 } else { 900 }
    $arguments = @('-d','GO-MO-P0','-u','root','--','systemd-run','--wait','--pipe','--quiet','--collect',
        "--unit=gomo-$Run-$Step",'--working-directory=/mnt/d/ML/BTLBigdata','--setenv=WSL_DISTRO_NAME=GO-MO-P0',
        '-p',"CPUQuota=$cpu",'-p',"MemoryMax=$memory",'-p','MemorySwapMax=0','-p','IOWeight=10',
        '-p','Nice=12','-p',"RuntimeMaxSec=$limit")
    if ($Step -eq 'dashboard') {
        $arguments += @('-p','TemporaryFileSystem=/tmp:size=1600M,mode=1777','-p','InaccessiblePaths=/run/mysqld')
    }
    if ($Step -eq 'clock') { $arguments += '--setenv=E2E_TRIAL_FAULT=after-marker' }
    $arguments += @('/bin/bash','lambda2/p8/e2e/run.sh',$Run,$Step)
    Write-Host "Starting $Run $Step"
    Start-Process -WindowStyle Hidden -FilePath wsl.exe -ArgumentList $arguments -PassThru -RedirectStandardOutput "$folder\$Step.log" -RedirectStandardError "$folder\$Step.err"
}

function Wait-CloneStage([System.Diagnostics.Process]$Process) {
    $Process.WaitForExit()
    if ($Process.ExitCode -ne 0) { throw "Stage failed. See $folder" }
}

function Wait-CloneReceipt([System.Diagnostics.Process]$Process,[string]$Pattern,[int]$Seconds) {
    $deadline = (Get-Date).AddSeconds($Seconds)
    do {
        $file = Get-Item -Path "$folder\$Pattern" -ErrorAction SilentlyContinue
        if ($file -and $file.Length -gt 0) { return $file }
        if ($Process.HasExited) { throw "Stopped before $Pattern" }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    throw "Timed out waiting for $Pattern"
}

try {
    Wait-CloneStage (Start-CloneStage 'sensors')
    $monitorProcess = Start-CloneStage 'live'
    Wait-CloneReceipt $monitorProcess 'cluster.json' 180 | Out-Null
    foreach ($step in 'route','cleaner','stream','bus','archive','ages','clock') {
        if ($monitorProcess.HasExited) { throw 'M17 stopped' }
        Wait-CloneStage (Start-CloneStage $step)
    }
    $dashboard = Start-CloneStage 'dashboard'
    $api = Wait-CloneReceipt $dashboard 'web-*\api.json' 360
    node lambda2/p8/e2e/browser.mjs $Run $api.Directory.Name
    if ($LASTEXITCODE) { throw 'Chrome failed' }
    Wait-CloneStage $dashboard
    Wait-CloneStage $monitorProcess
    Wait-CloneStage (Start-CloneStage 'verify')
    Wait-CloneStage (Start-CloneStage 'probe')
    python -B -m lambda2.p8.e2e.review $Run --save
    if ($LASTEXITCODE) { throw 'Final audit failed' }
} catch {
    if (-not (Test-Path -LiteralPath "$folder\stop")) {
        New-Item -Path "$folder\stop" -ItemType File -Value 'Rehearsal stopped' | Out-Null
    }
    throw
}
