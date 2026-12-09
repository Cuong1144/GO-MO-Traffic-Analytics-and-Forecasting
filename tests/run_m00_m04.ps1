$ErrorActionPreference = 'Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    New-Item -ItemType Directory -Path tests/runtime -Force | Out-Null
    python -B -m unittest discover -s M01 -p test_profile_gomo.py -v 2>&1 |
        Tee-Object -FilePath tests/runtime/m01.log
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    wsl -d GO-MO -u root -- setsid --wait bash M00/verify.sh 2>&1 |
        Tee-Object -FilePath tests/runtime/m00.log
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    # cmd applies native byte redirection even in Windows PowerShell 5.
    cmd /d /c 'rg -a --no-config --no-filename --no-line-number --color never "^[0-9]+,2022-01-01 0[0-1]:" data\traffic_data_2022.csv > tests\runtime\traffic-source.extract'
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    $integrationArgs = @(
        '-d', 'GO-MO', '-u', 'root', '--', 'setsid', '--wait', 'bash', 'tests/run_m00_m04.sh',
        '--traffic-extract', 'tests/runtime/traffic-source.extract'
    )
    wsl @integrationArgs 2>&1 |
        Tee-Object -FilePath tests/runtime/integration.log
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
} finally {
    Pop-Location
}
