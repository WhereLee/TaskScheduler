param(
    [int]$Total = 500,
    [int]$Concurrency = 10,
    [string]$Base = "http://localhost:9001"
)

# Load test target: /api/internal/submit immediate dispatch path (scheduler throughput)
# helloJob returns in ms so workers are not the bottleneck;
# the single-thread synchronous dispatcher inside scheduler-server is the subject under test.
$url = "$Base/api/internal/submit"
$body = '{"jobHandler":"helloJob","delaySeconds":0}'
$headers = @{ "X-Internal-Key" = "sched-internal-2026" }

$sw = [System.Diagnostics.Stopwatch]::StartNew()
$ok = 0; $fail = 0

$pool = [runspacefactory]::CreateRunspacePool(1, $Concurrency)
$pool.Open()
$jobs = @()
1..$Total | ForEach-Object {
    $ps = [powershell]::Create().AddScript({
        param($u, $b, $h)
        try {
            Invoke-RestMethod -Method Post -Uri $u -Headers $h -ContentType "application/json" -Body $b -TimeoutSec 30 | Out-Null
            "ok"
        } catch { "fail" }
    }).AddArgument($url).AddArgument($body).AddArgument($headers)
    $ps.RunspacePool = $pool
    $jobs += @{ PS = $ps; Handle = $ps.BeginInvoke() }
}
foreach ($j in $jobs) {
    $r = $j.PS.EndInvoke($j.Handle)
    if ($r -eq "ok") { $ok++ } else { $fail++ }
    $j.PS.Dispose()
}
$sw.Stop()
$pool.Close()

$elapsed = $sw.Elapsed.TotalSeconds
$tps = [math]::Round($Total / $elapsed, 1)
Write-Output "===== SUBMIT LOAD TEST ====="
Write-Output "total=$Total ok=$ok fail=$fail"
Write-Output "elapsed=$([math]::Round($elapsed,2))s"
Write-Output "submit-throughput=$tps tasks/sec"
