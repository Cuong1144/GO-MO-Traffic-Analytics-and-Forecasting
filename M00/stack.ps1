# Run from PowerShell. Keep one hidden WSL session while the stack is active.
$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    & wsl.exe -d GO-MO -u root -- bash M00/stack.sh @args
    $result = $LASTEXITCODE
    if ($result -eq 0 -and $args[0] -eq 'start') {
        Start-Process -FilePath wsl.exe -WindowStyle Hidden -WorkingDirectory $PWD.Path -ArgumentList @(
            '-d','GO-MO','-u','gomo','--','flock','-n','/var/lib/gomo/.stack-session.lock',
            'bash','M00/keep-stack.sh'
        )
    }
} finally {
    Pop-Location
}
exit $result
