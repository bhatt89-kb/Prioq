<#
    Prioq starvation measurement.
    One low-priority task is submitted, then high-priority tasks keep arriving
    faster than one worker can run them (1 per second against a 2 s task). The
    script reports how long the low task waited before a worker started it,
    first with aging off and then with aging on.

    Usage (from the project folder, with Docker running):
        docker compose build
        .\scripts\starvation.ps1
        .\scripts\starvation.ps1 -AgingSeconds 5 -FeedSeconds 60

    WARNING: it runs FLUSHALL on the compose Redis before each case, and it
    restarts the worker container with a different aging setting. At the end
    it scales workers back to 3.
#>
param(
    [int]$AgingSeconds = 5,   # aging interval for the second case (first case is always off)
    [int]$FeedSeconds = 60,   # how long high-priority tasks keep arriving
    [int]$MaxSeconds = 300    # give up waiting for the low task after this long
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
    Write-Warning "Prometheus did not report $n workers; waiting 60 s instead."
    Start-Sleep 60
}

function Measure-Case($aging) {
    Write-Host "== aging interval: $aging s (0 = off) =="
    $env:PRIOQ_AGING_INTERVAL_SECONDS = "$aging"
    docker compose up -d --scale worker=1 | Out-Null
    Wait-Api
    Wait-Workers 1
    docker compose exec -T redis redis-cli flushall | Out-Null

    $low = (Invoke-RestMethod -Method Post "$base/tasks" -ContentType "application/json" -Headers $headers `
        -Body '{"name":"send_email","priority":"low"}').id
    $highBody = '{"name":"send_email","priority":"high"}'

    $started = $null
    $feeding = $false
    $highWaiting = 0
    for ($t = 0; $t -lt $MaxSeconds; $t++) {
        if ($t -lt $FeedSeconds) {
            Invoke-RestMethod -Method Post "$base/tasks" -ContentType "application/json" -Headers $headers -Body $highBody | Out-Null
        }
        $task = Invoke-RestMethod "$base/tasks/$low"
        if ($task.started_at) {
            $started = $task
            $feeding = ($t -lt $FeedSeconds)
            $highWaiting = (Invoke-RestMethod "$base/stats").ready
            break
        }
        Start-Sleep 1
    }

    if ($started) {
        $wait = [math]::Round(([long]$started.started_at - [long]$started.created_at) / 1000, 1)
    } else {
        $wait = "more than $MaxSeconds"
    }
    Write-Host "     low task waited $wait s"
    [pscustomobject]@{
        AgingSeconds           = $aging
        LowTaskWaitSeconds     = $wait
        HighTasksStillArriving = $feeding
        HighTasksQueued        = $highWaiting
    }
}

try {
    $results = @()
    $results += Measure-Case 0
    $results += Measure-Case $AgingSeconds
} finally {
    Remove-Item Env:PRIOQ_AGING_INTERVAL_SECONDS -ErrorAction SilentlyContinue
    docker compose up -d --scale worker=3 | Out-Null
}

Write-Host ""
$results | Format-Table -AutoSize
