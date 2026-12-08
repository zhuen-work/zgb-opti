# Functional tests (v1.0.2 build; ft2_* tags) of risk actions and entry modes (real ticks, short windows). Results -> output/mste/ft_*
$r = "$PSScriptRoot\run_tester.ps1"
$w = @{ Symbol='XAUUSD'; From='2026.03.02'; To='2026.03.13'; Model=4; Deposit=100000; TimeoutSec=900 }
& $r -Tag ft2_daily  @w -Inputs @{InpDailyLossPct='0.10'}
& $r -Tag ft2_dd     @w -Inputs @{InpTotalDDPct='0.30'}
& $r -Tag ft2_emerg  @w -Inputs @{InpEmergencyHalt='true'}
& $r -Tag ft2_mode0  @w -Inputs @{InpA_EntryMode='0'; InpB_Enable='false'}
& $r -Tag ft2_mode2  @w -Inputs @{InpA_EntryMode='2'; InpB_Enable='false'}
& $r -Tag ft2_pyr    @w -Inputs @{InpA_Enable='false'; InpB_Pyramid='true'}
& $r -Tag ft2_news   @w -Inputs @{InpNewsFile='mste_news_test.csv'; InpB_Enable='false'}
& $r -Tag ft2_dailyclose @w -Inputs @{InpDailyLossPct='0.10'; InpDailyClosesAll='true'}
# regression: same window as the pre-change smoke runs; journals must be identical
& $r -Tag reg_xau_v102 @w
& $r -Tag reg_eu_v102 -Symbol EURUSD -From 2026.03.02 -To 2026.03.27 -Model 4 -Deposit 100000 -TimeoutSec 900
# holdout seal inside the EA: seal moved to 2026-03-06 must stop the run there
& $r -Tag ft2_seal @w -Inputs @{InpTesterSeal='2026.03.06 00:00'}
