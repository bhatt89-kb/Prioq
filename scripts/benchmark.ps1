<#
  Prioq scaling benchmark.
  Runs the same workload with different numbers of worker containers and prints
  how long the queue took to drain, tasks per second and speedup versus the first run.

  Usage (from the project folder, with Docker running):
    docker compose build
    .\scripts\benchmark.ps1
    .\scripts\benchmark.ps1 -Workers 1,3,5 -Tasks 60

  WARNING: it runs FLUSHALL on the compose Redis before each run, so any queued tasks
  and stored results in that Redis are deleted.

  The measured time includes submitting the tasks over HTTP (about a second for 50 tasks).
#>
param(
    [int[]]$Workers = @(1, 5),
    [int]$Tasks = 50,
    [string]$Task = "send_email",     # 2 s handler
    [int]$WarmupSeconds = 60
)

$ErrorActionPreference = "Stop"
$base = "http://localhost:8080"
$headers = @{ "X-API-Key" = $(if ($env:PRIOQ_API_KEY) { $env:PRIOQ_API_KEY } else { "dev-key-change-me" }) }

function Wait-Api {
    for ($i = 0; $i -lt 60; $i++) {
        try {
            if ((Invoke-RestMethod "$base/actuator/health").status -eq "UP") { return }
        } catch { }
        Start-Sleep 2
    }
    throw "The API did not become healthy within 2 minutes."
}

function Wait-Workers($n) {
    for ($i = 0; $i -lt 90; $i++) {
        try {
            $q = [uri]::EscapeDataString('count(up{job="worker"} == 1)')
            $r = Invoke-RestMethod "http://localhost:9090/api/v1/query?query=$q"
            if ($r.data.result.Count -gt 0 -and [int]$r.data.result[0].value[1] -eq $n) {
                Start-Sleep 5
                return
            }
        } catch { }
        Start-Sleep 2
    }
    Write-Warning "Prometheus did not report $n workers; using the fixed warmup instead."
    Start-Sleep $WarmupSeconds
}
$runs = @()
foreach ($n in $Workers) {
    Write-Host "== $n worker(s), $Tasks x $Task =="
    docker compose up -d --scale worker=$n | Out-Null
    Wait-Api
    Wait-Workers $n
    docker compose exec -T redis redis-cli flushall | Out-Null

    $sw = [Diagnostics.Stopwatch]::StartNew()
    1..$Tasks | ForEach-Object {
        Invoke-RestMethod -Method Post "$base/tasks" -ContentType "application/json" -Headers $headers `
            -Body "{`"name`":`"$Task`"}" | Out-Null
    }
    while ($true) {
        $s = Invoke-RestMethod "$base/stats"
        if ($s.ready -eq 0 -and $s.scheduled -eq 0 -and $s.processing -eq 0) { break }
        Start-Sleep -Milliseconds 250
    }
    $sw.Stop()

    $seconds = [math]::Round($sw.Elapsed.TotalSeconds, 1)
    Write-Host "   drained in $seconds s"
    $runs += [pscustomobject]@{ Workers = $n; Seconds = $seconds }
}

$first = $runs[0].Seconds
Write-Host ""
$runs | ForEach-Object {
    [pscustomobject]@{
        Workers     = $_.Workers
        Seconds     = $_.Seconds
        TasksPerSec = [math]::Round($Tasks / $_.Seconds, 2)
        Speedup     = [math]::Round($first / $_.Seconds, 2)
    }
} | Format-Table -AutoSize