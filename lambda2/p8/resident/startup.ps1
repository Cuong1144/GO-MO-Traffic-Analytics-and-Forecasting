#Requires -Version 5.1
param([ValidateSet('install','check','remove')][string]$Action='check')
$ErrorActionPreference='Stop'
$path=Join-Path ([Environment]::GetFolderPath('Startup')) 'GO-MO-P0 Lambda 2.lnk'
$exe=Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
$script=Join-Path $PSScriptRoot 'clone.ps1'
$arguments='-NoProfile -NonInteractive -WindowStyle Hidden -File "'+$script+'" start'
$shell=New-Object -ComObject WScript.Shell
if ($Action -eq 'install' -and !(Test-Path -LiteralPath $path)) {
    $link=$shell.CreateShortcut($path)
    $link.TargetPath=$exe
    $link.Arguments=$arguments
    $link.WorkingDirectory=$PSScriptRoot
    $link.Save()
}
if (!(Test-Path -LiteralPath $path)) { throw 'Missing shortcut' }
$link=$shell.CreateShortcut($path)
if ($link.TargetPath -ne $exe -or $link.Arguments -ne $arguments) { throw 'Unexpected shortcut' }
if ($Action -eq 'remove') { Remove-Item -LiteralPath $path } else { $link.Arguments }
