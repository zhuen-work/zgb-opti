# Compile MSTE_v1 with MetaEditor. Source of truth = research/eas/MSTE_v1/mql5 (this repo);
# the terminal copy under MQL5\Experts\MSTE_v1 is a build mirror. Log -> mql5/MSTE_v1_compile.log
$ErrorActionPreference = 'Stop'
$me   = 'C:\Program Files\Vantage International MT5\MetaEditor64.exe'
$tdir = "$env:APPDATA\MetaQuotes\Terminal\AE2CC2E013FDE1E3CDF010AA51C60400"
$src  = Join-Path $PSScriptRoot 'mql5'
$dst  = "$tdir\MQL5\Experts\MSTE_v1"
New-Item -ItemType Directory -Force "$dst\MSTE" | Out-Null
Copy-Item "$src\MSTE_v1.mq5" $dst -Force
Copy-Item "$src\MSTE\*.mqh" "$dst\MSTE" -Force
$log = "$dst\MSTE_v1_compile.log"
if (Test-Path $log) { Remove-Item $log }
$p = Start-Process $me -ArgumentList "/compile:`"$dst\MSTE_v1.mq5`"", "/log:`"$log`"" -PassThru -Wait
$text = Get-Content $log -Encoding Unicode
$text | Set-Content "$src\MSTE_v1_compile.log" -Encoding utf8
$text | Select-String -Pattern 'error|warning|Result' | ForEach-Object { $_.Line }
if (Test-Path "$dst\MSTE_v1.ex5") {
  Copy-Item "$dst\MSTE_v1.ex5" "$src\MSTE_v1.ex5" -Force
  (Get-FileHash "$src\MSTE_v1.ex5" -Algorithm SHA256).Hash.Substring(0,16)
}
