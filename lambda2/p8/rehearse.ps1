param([Parameter(Mandatory)][ValidatePattern('^p8s[1-9][0-9]{0,3}$')][string]$Run)
$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '../..')
try {
    python -B -m lambda2.p8.preflight $Run
    if ($LASTEXITCODE) { throw "Host preflight" }
    $tasks = @(Get-ScheduledTask)
    $found = @($tasks | Where-Object {
        ($_.TaskPath+$_.TaskName+($_.Actions.Execute -join ' ')+($_.Actions.Arguments -join ' ')) -match
            'BTLBigdata|go-mo|gomo|sqoop|oozie|flume|\bpig\b'
    } | Select-Object TaskName,State)
    @{ scanned=$tasks.Count; matches=$found } | ConvertTo-Json -Depth 4 |
        Set-Content "tests/runtime/lambda2_a18/$Run/tasks.json" -Encoding utf8
    wsl.exe -d GO-MO-P0 -u root -- bash lambda2/p8/run.sh $Run start kafka orc r0 r1 r2 r3 r4 finish
    if ($LASTEXITCODE) { throw "Stopped at failed stage. Preserve run and use new ID." }
    wsl.exe -d GO-MO-P0 -u root -- /usr/bin/python3 -B -m lambda2.p8.inspect_schedule $Run
    if ($LASTEXITCODE) { throw "Incomplete Oozie inventory" }
    python -B -m lambda2.p8.certify $Run --save
    if ($LASTEXITCODE) { throw "Review failed" }
} finally {
    Pop-Location
}
