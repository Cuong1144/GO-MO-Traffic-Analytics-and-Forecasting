# Run only against the restored distro. The V1 wrapper is left intact.
param(
    [Parameter(Mandatory, Position=0)][ValidatePattern('^[a-z0-9_-]+$')][string]$Release,
    [Parameter(Mandatory, Position=1)][string]$Action,
    [Parameter(ValueFromRemainingArguments)][string[]]$Options
)
$ErrorActionPreference = 'Stop'
$active = (wsl.exe --list --running --quiet) -replace "\x00",''
if ($active -contains 'GO-MO') { throw 'GO-MO is running. Do not start a clone with overlapping infrastructure ports.' }
$dir = "/opt/gomo-v2/$Release"
wsl.exe -d GO-MO-P0 -u root --cd $dir -- bash lambda2/run.sh $Action @Options
$result = $LASTEXITCODE
if ($result -eq 0 -and $Action -in 'start','resume') {
    Start-Process -FilePath wsl.exe -WindowStyle Hidden -ArgumentList @(
        '-d','GO-MO-P0','-u','gomo','--cd',$dir,'--','flock','-n',
        '/var/lib/gomo/v2/locks/session','bash','lambda2/keep-stack.sh'
    )
}
exit $result
