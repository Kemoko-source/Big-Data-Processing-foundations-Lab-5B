# sample_defender.ps1 -Out <csv> [-Seconds N]: every 5 s, the CPU of Microsoft Defender's two
# processes (MsMpEng, the antivirus engine; MsSense, Defender for Endpoint) as % of ONE core,
# and Windows' total CPU %, with UTC times. Written for the flash-sale repeat (x3flash_r3, 20 Dec
# 2026), when Defender was seen busy on the host while a load step ran: it shows whether a slow
# step coincided with a Defender scan. Read-only: it only reads Windows performance counters.
# Started by scripts/load_step.sh --defender (in the background, for the step's length), or by
# hand from PowerShell:
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/sample_defender.ps1 `
#       -Out evidence/load/<label>/security_cpu.csv -Seconds 900
# A process that is not running gives an empty value in its column.
param([Parameter(Mandatory = $true)][string]$Out, [int]$Seconds = 900)
"at,msmpeng_pct_one_core,mssense_pct_one_core,windows_total_pct" | Set-Content -Encoding ascii $Out
$end = (Get-Date).AddSeconds($Seconds)
$counters = '\Process(MsMpEng)\% Processor Time', '\Process(MsSense)\% Processor Time',
            '\Processor(_Total)\% Processor Time'
while ((Get-Date) -lt $end) {
    $sample = Get-Counter -Counter $counters -SampleInterval 5 -MaxSamples 1 -ErrorAction SilentlyContinue
    $values = @{}
    foreach ($counter in $sample.CounterSamples) { $values[$counter.Path] = [math]::Round($counter.CookedValue) }
    $engine = ($values.GetEnumerator() | Where-Object { $_.Key -like '*msmpeng*' } | Select-Object -First 1).Value
    $sense = ($values.GetEnumerator() | Where-Object { $_.Key -like '*mssense*' } | Select-Object -First 1).Value
    $total = ($values.GetEnumerator() | Where-Object { $_.Key -like '*_total*' } | Select-Object -First 1).Value
    $at = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    "$at,$engine,$sense,$total" | Add-Content -Encoding ascii $Out
}
