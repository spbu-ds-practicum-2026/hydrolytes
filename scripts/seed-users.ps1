<#
.SYNOPSIS
    Одноразовый сид demo-пользователей mail_user на всех шардах стенда.

.DESCRIPTION
    В schema.sql нет INSERT с тестовыми пользователями, а Mail без строк
    mail_user не работает (нет кого показать в by_address, FK на message).

    Сид идемпотентен: повторный запуск ничего не ломает (ON CONFLICT DO NOTHING).
    Явные id фиксируются, потому что на них опираются примеры из docs/api.md
    (X-User-Id: 1) и сценарий миграции (user_id 15 и 30).

    Строки вставляются на КАЖДЫЙ шард (реестр повторяется целиком) — так
    маршрутизация по кольцу и FK работают независимо от того, где лежит строка.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\seed-users.ps1
#>
[CmdletBinding()]
param(
    [hashtable]$Shards = @{
        shard1 = @("5433", "5434")
        shard2 = @("6433", "6434")
        shard3 = @("7433", "7434")
    },
    [string]$PgHost = "localhost"
)

if ($env:PGBIN) { $psql = Join-Path $env:PGBIN "psql.exe" } else { $psql = "psql" }
if (-not (Get-Command $psql -ErrorAction SilentlyContinue)) {
    Write-Host "psql не найден. Задай переменную PGBIN (например D:\Postgre\bin) или добавь psql в PATH." -ForegroundColor Red
    exit 1
}

$sql = @"
INSERT INTO mail_user (id, email)
OVERRIDING SYSTEM VALUE
VALUES
  (1,  'alice@mail.example'),
  (2,  'bob@mail.example'),
  (3,  'carol@mail.example'),
  (15, 'dave@mail.example'),
  (30, 'erin@mail.example')
ON CONFLICT DO NOTHING;
"@

$failed = @()
foreach ($name in ($Shards.Keys | Sort-Object)) {
    $done = $false
    foreach ($port in $Shards[$name]) {
        $out = & $psql -h $PgHost -p $port -U postgres -d postgres -tA -c $sql 2>&1
        if ($LASTEXITCODE -eq 0) {
            Write-Host ("  {0}: сид применён через порт {1}" -f $name, $port) -ForegroundColor Green
            $done = $true
            break
        }
        $err = ($out -join " ").Trim()
        if ($err -match "read-only|cannot execute") {
            Write-Host ("  {0}: порт {1} — это реплика, пробую следующий узел..." -f $name, $port) -ForegroundColor DarkGray
            continue
        }
        Write-Host ("  {0}: порт {1} не принял сид: {2}" -f $name, $port, $err) -ForegroundColor Yellow
    }
    if (-not $done) { $failed += $name }
}

if ($failed.Count -gt 0) {
    Write-Host ""
    Write-Host ("Шарды не отвечали: {0}" -f ($failed -join ", ")) -ForegroundColor Yellow
    Write-Host "  shard3 так и не запускался — это нормально, сид для него можно не применять." -ForegroundColor Yellow
    Write-Host "  Если не отвечает shard1/shard2 — подними узлы стенда и повтори запуск." -ForegroundColor Yellow
}

Write-Host ""
Write-Host "Готово. Дальше: powershell -ExecutionPolicy Bypass -File scripts\export-users.ps1" -ForegroundColor Green
exit 0
