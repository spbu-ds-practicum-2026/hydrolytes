<#
.SYNOPSIS
    Экспорт пользователей mail_user со всех шардов в config/users.json.

.DESCRIPTION
    config/users.json — это USERS_FILE, который читают Mail и SMTP-Gateway
    (services/mail/core.py, функция load_users). Без файла Mail не стартует.

    SELECT выполняется на каждом порту по очереди: чтение работает и на
    мастере, и на реплике, поэтому перечислены оба порта каждого шарда.
    Строки из всех шардов объединяются в один словарь {id: email}.
    Повторный запуск перезаписывает файл.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts\export-users.ps1
#>
[CmdletBinding()]
param(
    [string]$Out = "",
    [string[]]$Ports = @("5433", "5434", "6433", "6434", "7433", "7434"),
    [string]$PgHost = "localhost"
)

if ($env:PGBIN) { $psql = Join-Path $env:PGBIN "psql.exe" } else { $psql = "psql" }
if (-not (Get-Command $psql -ErrorAction SilentlyContinue)) {
    Write-Host "psql не найден. Задай переменную PGBIN (например D:\Postgre\bin) или добавь psql в PATH." -ForegroundColor Red
    exit 1
}

if (-not $Out) {
    $repoRoot = Split-Path -Parent $PSScriptRoot
    $Out = Join-Path $repoRoot "config\users.json"
}

$sql = "SELECT coalesce(json_object_agg(id, email)::text, '') FROM mail_user;"
$merged = [ordered]@{}
$total = 0
$portsOk = 0

foreach ($port in $Ports) {
    $line = & $psql -h $PgHost -p $port -U postgres -d postgres -tA -c $sql 2>$null
    if ($LASTEXITCODE -ne 0) {
        Write-Host ("    порт {0}: недоступен" -f $port) -ForegroundColor DarkGray
        continue
    }
    $json = ($line -join "").Trim()
    if ($json -eq "") {
        Write-Host ("    порт {0}: отвечает, но mail_user пуст" -f $port) -ForegroundColor DarkGray
        continue
    }
    $portsOk++
    $obj = $json | ConvertFrom-Json
    foreach ($p in $obj.PSObject.Properties) {
        $id = [string]$p.Name
        $email = [string]$p.Value
        if ($merged.Contains($id)) {
            if ($merged[$id] -ne $email) {
                Write-Warning ("user_id {0}: email расходится между шардами ('{1}' vs '{2}') — оставляю первый" -f $id, $merged[$id], $email)
            }
            continue
        }
        $merged[$id] = $email
        $total++
    }
    Write-Host ("    порт {0}: прочитан" -f $port) -ForegroundColor DarkGreen
}

if ($merged.Count -eq 0) {
    Write-Host ""
    Write-Host "НИЧЕГО НЕ ЭКСПОРТИРОВАНО — файл не записан." -ForegroundColor Red
    if ($portsOk -eq 0) {
        Write-Host "  Причина: ни один порт шард не ответил. Запусти узлы стенда (5433/6433 и т.д.)." -ForegroundColor Yellow
    } else {
        Write-Host "  Причина: mail_user пуст на всех шардах. Выполни один раз:" -ForegroundColor Yellow
        Write-Host "    powershell -ExecutionPolicy Bypass -File scripts\seed-users.ps1" -ForegroundColor Yellow
    }
    exit 1
}

$dir = Split-Path -Parent $Out
if (-not (Test-Path $dir)) { New-Item -ItemType Directory -Path $dir | Out-Null }
$json = ConvertTo-Json -InputObject $merged
[System.IO.File]::WriteAllText($Out, $json, (New-Object System.Text.UTF8Encoding($false)))

Write-Host ""
Write-Host ("OK: {0}" -f $Out) -ForegroundColor Green
Write-Host ("   пользователей: {0}  (id: {1})" -f $total, (($merged.Keys | Sort-Object) -join ", "))
Write-Host "   Mail и SMTP Gateway читают файл при старте — после изменений перезапусти их."
exit 0
