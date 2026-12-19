param(
    [string]$BaseUrl = "http://localhost:30090",
    [int]$DurationSeconds = 45
)

$ErrorActionPreference = "Stop"
$tag = Get-Date -Format "HHmmss"

Write-Host "[1/3] Registering demo users (tag=$tag)..."
$a1 = Invoke-RestMethod -Method Post "$BaseUrl/api/auth/register" -ContentType "application/json" -Body (@{ username = "authorA_$tag"; password = "password123" } | ConvertTo-Json -Compress)
$a2 = Invoke-RestMethod -Method Post "$BaseUrl/api/auth/register" -ContentType "application/json" -Body (@{ username = "authorB_$tag"; password = "password123" } | ConvertTo-Json -Compress)
$rd = Invoke-RestMethod -Method Post "$BaseUrl/api/auth/register" -ContentType "application/json" -Body (@{ username = "reader_$tag";  password = "password123" } | ConvertTo-Json -Compress)
Write-Host "      authorA id=$($a1.user.id) (shard $($a1.user.id % 2)), authorB id=$($a2.user.id) (shard $($a2.user.id % 2)), reader id=$($rd.user.id)"

Invoke-RestMethod -Method Post "$BaseUrl/api/users/$($a1.user.id)/follow" -Headers @{ Authorization = $rd.token } | Out-Null
Invoke-RestMethod -Method Post "$BaseUrl/api/users/$($a2.user.id)/follow" -Headers @{ Authorization = $rd.token } | Out-Null

Write-Host "[2/3] Streaming continuous publish + feed read traffic for ${DurationSeconds}s (keep http://localhost:30300 open!)..."
$deadline = (Get-Date).AddSeconds($DurationSeconds)
$round = 0
$posts = 0
$reads = 0

while ((Get-Date) -lt $deadline) {
    $round++
    Invoke-RestMethod -Method Post "$BaseUrl/api/articles" -ContentType "application/json" -Headers @{ Authorization = $a1.token } -Body (@{ title = "A-post-$round"; preview = "metrics"; content = "Feed obs A $round" } | ConvertTo-Json -Compress) | Out-Null
    Invoke-RestMethod -Method Post "$BaseUrl/api/articles" -ContentType "application/json" -Headers @{ Authorization = $a2.token } -Body (@{ title = "B-post-$round"; preview = "metrics"; content = "Feed obs B $round" } | ConvertTo-Json -Compress) | Out-Null
    $posts += 2

    1..4 | ForEach-Object {
        Invoke-RestMethod -Method Get "$BaseUrl/api/feed?size=10" -Headers @{ Authorization = $rd.token } | Out-Null
        $reads++
    }

    if ($round % 5 -eq 0) {
        $left = [math]::Max(0, [int]($deadline - (Get-Date)).TotalSeconds)
        Write-Host "      sent posts=$posts, feed_reads=$reads (${left}s left)..."
    }
    Start-Sleep -Milliseconds 200
}

Write-Host "[3/3] Done! Total posts=$posts, feed_reads=$reads. Refresh http://localhost:30300 (top-right Refresh = 5s)!"
