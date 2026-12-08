# Pre-registered research runs (docs/mste/BACKTEST-PLAN.md §5). Sequential: the terminal is exclusive.
# Full real-tick window covers TRAIN+VAL+TEST; partitions are separated in scripts/mste_analyze.py.
param([string[]]$Only = @())
$r = "$PSScriptRoot\run_tester.ps1"
$F = '2024.10.21'; $T = '2026.08.28'
$res = @{ InpTotalDDPct = '100'; InpDailyLossPct = '100' }      # observe the full distribution
function Merge($a, $b) { $h = @{}; foreach ($k in $a.Keys) { $h[$k] = $a[$k] }; foreach ($k in $b.Keys) { $h[$k] = $b[$k] }; $h }
$A  = Merge $res @{ InpB_Enable = 'false'; InpC_Enable = 'false' }
$B  = Merge $res @{ InpA_Enable = 'false'; InpC_Enable = 'false' }
$C  = Merge $res @{ InpA_Enable = 'false'; InpB_Enable = 'false'; InpMaxLotsPerTrade = '20' }
$Cng = Merge $C @{ InpC_MinRewardCost = '0'; InpC_SpreadVsMedian = '99'; InpC_MaxBWPct = '1'; InpC_MaxADX = '100' }
$runs = @(
  @{ Tag = 'A_main';      Symbol = 'XAUUSD'; Model = 4; From = $F; To = $T; Inputs = $A },
  @{ Tag = 'B_main';      Symbol = 'XAUUSD'; Model = 4; From = $F; To = $T; Inputs = $B },
  @{ Tag = 'C_main_EU';   Symbol = 'EURUSD'; Model = 4; From = $F; To = $T; Inputs = $C },
  @{ Tag = 'C_main_GU';   Symbol = 'GBPUSD'; Model = 4; From = $F; To = $T; Inputs = $C },
  @{ Tag = 'C_main_UJ';   Symbol = 'USDJPY'; Model = 4; From = $F; To = $T; Inputs = $C },
  @{ Tag = 'A_abl_plain'; Symbol = 'XAUUSD'; Model = 4; From = $F; To = $T; Inputs = (Merge $A @{ InpA_TrendFilter = 'false'; InpA_UseRangeFilter = 'false' }) },
  @{ Tag = 'A_mode0';     Symbol = 'XAUUSD'; Model = 4; From = $F; To = $T; Inputs = (Merge $A @{ InpA_EntryMode = '0' }) },
  @{ Tag = 'A_mode2';     Symbol = 'XAUUSD'; Model = 4; From = $F; To = $T; Inputs = (Merge $A @{ InpA_EntryMode = '2' }) },
  @{ Tag = 'B_abl_nopb';  Symbol = 'XAUUSD'; Model = 4; From = $F; To = $T; Inputs = (Merge $B @{ InpB_RequirePullback = 'false' }) },
  @{ Tag = 'B_pyr';       Symbol = 'XAUUSD'; Model = 4; From = $F; To = $T; Inputs = (Merge $B @{ InpB_Pyramid = 'true' }) },
  @{ Tag = 'C_nogate_EU'; Symbol = 'EURUSD'; Model = 4; From = $F; To = $T; Inputs = $Cng },
  @{ Tag = 'C_nogate_GU'; Symbol = 'GBPUSD'; Model = 4; From = $F; To = $T; Inputs = $Cng },
  @{ Tag = 'C_nogate_UJ'; Symbol = 'USDJPY'; Model = 4; From = $F; To = $T; Inputs = $Cng },
  @{ Tag = 'A_ext';       Symbol = 'XAUUSD'; Model = 1; From = '2020.01.06'; To = '2024.10.15'; Inputs = $A },
  @{ Tag = 'B_ext';       Symbol = 'XAUUSD'; Model = 1; From = '2020.01.06'; To = '2024.10.15'; Inputs = $B }
)
foreach ($x in $runs) {
  if ($Only.Count -gt 0 -and $Only -notcontains $x.Tag) { continue }
  & $r -Tag $x.Tag -Symbol $x.Symbol -From $x.From -To $x.To -Model $x.Model -Deposit 100000 -TimeoutSec 7200 -Inputs $x.Inputs
}
Stop-Process -Name terminal64 -Force -ErrorAction SilentlyContinue
Write-Host 'RESEARCH QUEUE DONE'
