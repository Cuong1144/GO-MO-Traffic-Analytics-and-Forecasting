$ErrorActionPreference='Stop'
$pattern='(?i)gomo|go-mo|BTLBigdata|\b(8767|18767|28880|10000|10002|19083|19870|9092|19000|13306|11000|9870)\b'
$ports=8767,18767,28880,10000,10002,19083,19870,9092,19000,13306,11000,9870
$dsns=@(Get-OdbcDsn)
$tasks=@(Get-ScheduledTask)
$svcs=@(Get-CimInstance Win32_Service)
$tcp=@(Get-NetTCPConnection -State Established)
$proxy=@(netsh interface portproxy show all | Where-Object {$_ -match $pattern})
[ordered]@{
at=(Get-Date -Format o)
dsnTotal=$dsns.Count
dsnMatches=@($dsns | Where-Object {($_ | ConvertTo-Json -Depth 5 -Compress -WarningAction SilentlyContinue) -match $pattern} | Select-Object DsnType,DriverName)
taskTotal=$tasks.Count
taskMatches=@($tasks | Where-Object {(($_.Actions.Execute + ' ' + $_.Actions.Arguments) -join ' ') -match $pattern} | Select-Object TaskName,State)
servicesTotal=$svcs.Count
serviceMatches=@($svcs | Where-Object PathName -Match $pattern | Select-Object Name,State)
connections=@($tcp | Where-Object {$_.LocalPort -in $ports -or $_.RemotePort -in $ports} | Select-Object LocalPort,RemotePort,OwningProcess)
portproxyCount=$proxy.Count
} | ConvertTo-Json -Depth 4
