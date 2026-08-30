# Execution-lab tester runner â€” 4 windows x {Model 4 real-tick, Model 1 M1-OHLC}.
# Read-only research; each run writes exec_lab_ledger_mt5_<tag>.csv to Common\Files.
$ErrorActionPreference = 'Stop'
$term = 'C:\Program Files\Vantage International MT5\terminal64.exe'
$tdir = "$env:APPDATA\MetaQuotes\Terminal\AE2CC2E013FDE1E3CDF010AA51C60400"
$lab  = 'C:\Users\Zhu-En\zgb-opti\output\fresh_research\execution_lab'
$common = "$env:APPDATA\MetaQuotes\Terminal\Common\Files"
$profiles = "$tdir\MQL5\Profiles\Tester"
New-Item -ItemType Directory -Force $profiles | Out-Null

$windows = @(
  @{tag='w1'; from='2026.02.20'; to='2026.02.24'},
  @{tag='w2'; from='2026.03.06'; to='2026.03.10'},
  @{tag='w3'; from='2026.05.28'; to='2026.05.30'},
  @{tag='w4'; from='2026.06.16'; to='2026.06.19'}
)
$models = @(4, 1)

foreach ($m in $models) {
  foreach ($w in $windows) {
    $tag = "$($w.tag)m$m"
    $set = "execlab_$tag.set"
    @("InpScenarioFile=exec_lab_scenarios.csv", "InpLedgerTag=$tag", "InpMagicBase=90000") |
      Set-Content "$profiles\$set" -Encoding ASCII
    $ini = "$lab\tester_$tag.ini"
    @(
      '[Tester]'
      'Expert=ExecLab_v1.ex5'
      'Symbol=XAUUSD'
      'Period=M1'
      "Model=$m"
      'Optimization=0'
      "FromDate=$($w.from)"
      "ToDate=$($w.to)"
      'Deposit=100000'
      'Currency=USD'
      'Leverage=500'
      "ExpertParameters=$set"
      'Visual=0'
      'ShutdownTerminal=1'
      "Report=$lab\rep_$tag"
      'ReplaceReport=1'
    ) | Set-Content $ini -Encoding ASCII
    Stop-Process -Name terminal64 -Force -ErrorAction SilentlyContinue
    Start-Sleep 2
    Write-Host "=== RUN $tag  $($w.from) -> $($w.to)  Model=$m ==="
    $p = Start-Process $term -ArgumentList "/config:$ini" -PassThru
    $p.WaitForExit(600000) | Out-Null
    if (-not $p.HasExited) { Write-Host "TIMEOUT $tag"; Stop-Process $p -Force }
    Start-Sleep 2
    $led = "$common\exec_lab_ledger_mt5_$tag.csv"
    if (Test-Path $led) {
      Copy-Item $led "$lab\ledger_mt5_$tag.csv" -Force
      $n = (Get-Content $led | Measure-Object -Line).Lines
      Write-Host "  ledger rows: $n"
    } else { Write-Host "  NO LEDGER PRODUCED for $tag" }
  }
}
Stop-Process -Name terminal64 -Force -ErrorAction SilentlyContinue
Write-Host 'ALL RUNS DONE'

