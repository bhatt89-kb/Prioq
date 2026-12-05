<#
    Prioq crash-recovery test.
    Submits a batch of tasks to 5 workers, then kills worker containers with
    "docker kill" (SIGKILL, no graceful shutdown) while the queue is draining.
    When the queue is empty it checks every task and reports how many reached
    a terminal state. A task held by a killed worker sits in PROCESSING until the
    reaper's visibility timeout expires, then it is recovered by a surviving worker.

    Usage (from the project folder, with Docker running):
        docker compose build
        .\scripts\crash-recovery.ps1
        .\scripts\crash-recovery.ps1 -Tasks 100 -Kills 3 -KillEverySeconds 10

    WARNING: it runs FLUSHALL on the compose Redis first, kills worker containers,
    and scales workers back to 3 at the end.
#>
param(
    [int]$Tasks = 100,
    [int]$Kills = 3,
    [int]$KillEverySeconds = 10,
    [string]$Task = "send_email",     # 2 s handler
    [int]$MaxSeconds = 300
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

try {
    Write-Host "== starting 5 workers =="
    docker compose up -d --scale worker=5 | Out-Null
    Wait-Api
    Wait-Workers 5
    docker compose exec -T redis redis-cli flushall | Out-Null

    $ids = New-Object System.Collections.Generic.List[string]
    $sw = [Diagnostics.Stopwatch]::StartNew()
    1..$Tasks | ForEach-Object {
        $r = Invoke-RestMethod -Method Post "$base/tasks" -ContentType "application/json" -Headers $headers `
            -Body "{`"name`":`"$Task`"}"
        $ids.Add($r.id)
    }
    Write-Host "submitted $Tasks x $Task"

    $killed = 0
    $nextKill = $KillEverySeconds
    while ($true) {
        if ($sw.Elapsed.TotalSeconds -gt $MaxSeconds) { Write-Warning "gave up waiting after $MaxSeconds s"; break }

        if ($killed -lt $Kills -and $sw.Elapsed.TotalSeconds -ge $nextKill) {
            $names = @(docker ps --filter "name=worker" --format "{{.Names}}")
            if ($names.Count -gt 1) {
                $victim = $names | Get-Random
                docker kill $victim | Out-Null
                $killed++
                Write-Host ("   killed {0} at {1} s" -f $victim, [math]::Round($sw.Elapsed.TotalSeconds, 1))
            }
            $nextKill += $KillEverySeconds
        }

        $s = Invoke-RestMethod "$base/stats"
        if ($killed -ge $Kills -and $s.ready -eq 0 -and $s.scheduled -eq 0 -and $s.processing -eq 0) { break }
        Start-Sleep -Milliseconds 500
    }
    $drain = [math]::Round($sw.Elapsed.TotalSeconds, 1)

    $completed = 0; $failed = 0; $other = 0; $retried = 0
    foreach ($id in $ids) {
        $t = Invoke-RestMethod "$base/tasks/$id"
        switch ($t.status) {
            "COMPLETED" { $completed++ }
            "FAILED"    { $failed++ }
            default     { $other++ }
        }
        if ($t.retries -and [int]$t.retries -gt 0) { $retried++ }
    }

    Write-Host ""
    [pscustomobject]@{
        Submitted          = $Tasks
        WorkersKilled      = $killed
        Completed          = $completed
        DeadOrFailed       = $failed
        NotFinished        = $other
        TasksWithRetry     = $retried
        SecondsToDrain     = $drain
    } | Format-List

    if ($completed -eq $Tasks) {
        Write-Host "PASS: all $Tasks tasks completed after $killed worker kill(s)." -ForegroundColor Green
    } else {
        Write-Host "FAIL: $($Tasks - $completed) task(s) did not complete." -ForegroundColor Red
    }
} finally {
    docker compose up -d --scale worker=3 | Out-Null
}
