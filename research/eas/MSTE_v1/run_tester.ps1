# Run one MSTE_v1 Strategy Tester pass and collect artifacts.
# Usage: run_tester.ps1 -Tag a_train -Symbol XAUUSD -From 2024.10.21 -To 2025.09.30 -Model 4 -Inputs @{InpB_Enable='false'}
# Artifacts -> output/mste/<Tag>/ (report .htm, audit log, trade journal, tester log excerpt, ini, set)
param(
  [Parameter(Mandatory)] [string]$Tag,
  [string]$Symbol = 'XAUUSD',
  [Parameter(Mandatory)] [string]$From,
  [Parameter(Mandatory)] [string]$To,
  [int]$Model = 4,                 # 4 = every tick based on real ticks, 1 = 1-minute OHLC
  [int]$Delay = 0,                 # tester ExecutionMode: 0 normal, >0 fixed delay ms, -1 random
  [int]$Deposit = 10000,
  [hashtable]$Inputs = @{},
  [int]$TimeoutSec = 3600
)
$ErrorActionPreference = 'Stop'
# Holdout seal (DECISIONS D-02): refuse any test window reaching 2026-09-01 or later.
$toDate = [datetime]::ParseExact($To, 'yyyy.MM.dd', $null)
if ($toDate -ge [datetime]'2026-09-01') { throw "HOLDOUT VIOLATION: ToDate $To >= 2026-09-01" }

$term   = 'C:\Program Files\Vantage International MT5\terminal64.exe'
$tdir   = "$env:APPDATA\MetaQuotes\Terminal\AE2CC2E013FDE1E3CDF010AA51C60400"
$common = "$env:APPDATA\MetaQuotes\Terminal\Common\Files"
$repo   = (Resolve-Path "$PSScriptRoot\..\..\..").Path
$out    = Join-Path $repo "output\mste\$Tag"
New-Item -ItemType Directory -Force $out | Out-Null

$runTag = $Tag
$set = "mste_$Tag.set"
$lines = @("InpRunTag=$runTag", 'InpShowPanel=false', 'InpLogJournal=false')
foreach ($k in $Inputs.Keys) { $lines += "$k=$($Inputs[$k])" }
$lines | Set-Content "$tdir\MQL5\Profiles\Tester\$set" -Encoding ASCII
Copy-Item "$tdir\MQL5\Profiles\Tester\$set" "$out\$set" -Force

$ini = "$out\tester.ini"
@('[Tester]', 'Expert=MSTE_v1\MSTE_v1.ex5', "Symbol=$Symbol", 'Period=M15', "Model=$Model",
  'Optimization=0', "FromDate=$From", "ToDate=$To", 'ForwardMode=0', "Deposit=$Deposit",
  'Currency=USD', 'Leverage=500', "ExecutionMode=$Delay", "ExpertParameters=$set",
  'Visual=0', 'ShutdownTerminal=1', "Report=mste_report_$Tag", 'ReplaceReport=1') | Set-Content $ini -Encoding ASCII

foreach ($f in @("MSTE_trades_$($Symbol)_$runTag.csv")) { if (Test-Path "$common\$f") { Remove-Item "$common\$f" } }
Get-ChildItem $common -Filter "MSTE_*_$($Symbol)_$runTag.csv" -ErrorAction SilentlyContinue | Remove-Item

Stop-Process -Name terminal64 -Force -ErrorAction SilentlyContinue; Start-Sleep 2
$t0 = Get-Date
$p = Start-Process $term -ArgumentList "/config:$ini" -PassThru
if (-not $p.WaitForExit($TimeoutSec * 1000)) { Stop-Process $p -Force; Write-Host "TIMEOUT $Tag"; exit 2 }
Start-Sleep 2
$secs = [int]((Get-Date) - $t0).TotalSeconds

Get-ChildItem $common -Filter "MSTE_*$runTag.csv" | ForEach-Object { Copy-Item $_.FullName $out -Force }
# tester writes reports only inside the terminal data folder (absolute paths are ignored)
Get-ChildItem $tdir -Filter "mste_report_$Tag*" | ForEach-Object { Move-Item $_.FullName (Join-Path $out ($_.Name -replace "mste_report_$Tag", 'report')) -Force }
$tl = Get-ChildItem "$tdir\Tester\logs" | Sort-Object LastWriteTime -Desc | Select-Object -First 1
$log = Get-Content $tl.FullName -Encoding Unicode | Where-Object { $_ -match 'real ticks|generat|final balance|Test passed|MSTE|error|INIT' }
$log | Select-Object -Last 40 | Set-Content "$out\tester_log_excerpt.txt" -Encoding utf8
$jr = Get-ChildItem $out -Filter "MSTE_trades_*.csv" | Select-Object -First 1
$n = if ($jr) { (Get-Content $jr.FullName | Measure-Object -Line).Lines - 1 } else { -1 }
$fb = ($log | Select-String 'final balance' | Select-Object -Last 1).Line
$rt = ($log | Select-String 'real ticks begin' | Select-Object -Last 1).Line
Write-Host "DONE $Tag  ${secs}s  trades=$n  | $fb | $rt"
