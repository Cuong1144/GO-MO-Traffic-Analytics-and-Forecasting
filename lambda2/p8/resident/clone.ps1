#Requires -Version 5.1
param([ValidateSet('start','status','submit','pause','resume')][string]$Action='status',
      [ValidatePattern('^[a-zA-Z0-9_-]{1,48}$')][string]$Request)
$ErrorActionPreference='Stop'
$running=@(wsl.exe --list --running --quiet | ForEach-Object { ($_ -replace "\x00",'').Trim() })
if ($LASTEXITCODE -or 'GO-MO' -in $running) { throw 'Check GO-MO isolation before starting the clone' }
if ($Action -ne 'start' -and 'GO-MO-P0' -notin $running) { throw 'Clone stopped' }
function Invoke-CloneCommand {
    wsl.exe -d GO-MO-P0 -u root --cd /opt/gomo-p8 -- @args
    if ($LASTEXITCODE) { throw 'Clone command failed' }
}
switch ($Action) {
    'start' {
        if ('GO-MO-P0' -notin $running) {
            $ports = [System.Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners().Port
            foreach ($port in 18042,18088,19000,11020,19866,19867,19864,19870,19888,10033,13306,8040,13562,8030,8031,8032,8033,19083,9092,9093,11000,10000,10002,28880,28881,28882,39092,39093) {
                if ($port -in $ports) { throw "Port $port busy" }
            }
        }
        Invoke-CloneCommand systemctl is-enabled gomo-p8-worker.service gomo-p8-feed.service gomo-p8-serve.service gomo-p8-watch.timer
        Start-Process -FilePath wsl.exe -WindowStyle Hidden -ArgumentList '-d GO-MO-P0 -u root -- /bin/bash /opt/gomo-p8/keep.sh'
    }
    'status' {
        Invoke-CloneCommand python3 -B lambda2/p8/resident/inspect_service.py
    }
    'submit' {
        if (-not $Request) { throw 'Request ID required' }
        Invoke-CloneCommand python3 -B lambda2/p8/resident/agent.py submit $Request
    }
    'pause' {
        Invoke-CloneCommand systemctl stop gomo-p8-worker.service
    }
    'resume' {
        Invoke-CloneCommand systemctl start gomo-p8-worker.service
    }
}
