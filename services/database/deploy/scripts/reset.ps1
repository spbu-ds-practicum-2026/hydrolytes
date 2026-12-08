# reset.ps1 — остановить стенд и (по желанию) снести каталоги данных.
#
#   .\reset.ps1            остановить ВСЕ кластеры (оба шарда), данные сохранить
#   .\reset.ps1 -Stop      то же самое (явная форма)
#   .\reset.ps1 -Wipe      остановить и удалить C:\pgstand (с подтверждением)
#
# ВНИМАНИЕ: -Wipe стирает все данные стенда безвозвратно.

param(
    [switch]$Stop,
    [switch]$Wipe,
    [string]$PGBIN = ""
)

$ErrorActionPreference = "Stop"
chcp 65001 | Out-Null

# ---------- где наш PostgreSQL ----------
if (-not $PGBIN) { $PGBIN = $env:PGBIN }
if (-not $PGBIN) { $PGBIN = "D:\Postgre\bin" }
if (-not (Test-Path "$PGBIN\pg_ctl.exe")) {
    Write-Host "Не найден pg_ctl в $PGBIN (укажи: .\reset.ps1 -PGBIN 'D:\Postgre\bin')" -ForegroundColor Red
    exit 1
}

$ROOT = "C:\pgstand"

# все шарды стенда: мастер + реплика (shard3 появляется с флагом -Shard3)
foreach ($dir in @(
    "$ROOT\shard1", "$ROOT\shard1-replica",
    "$ROOT\shard2", "$ROOT\shard2-replica",
    "$ROOT\shard3", "$ROOT\shard3-replica"
)) {
    if (Test-Path "$dir\PG_VERSION") {
        Write-Host "Останавливаю $dir" -ForegroundColor Cyan
        & "$PGBIN\pg_ctl.exe" -D $dir -m fast stop 2>$null
    }
}

if ($Wipe) {
    $answer = Read-Host "Удалить $ROOT со всеми данными стенда? Введите yes для подтверждения"
    if ($answer -eq "yes") {
        Remove-Item -Recurse -Force $ROOT
        Write-Host "Каталог $ROOT удалён" -ForegroundColor Yellow
    } else {
        Write-Host "Отменено, каталоги оставлены" -ForegroundColor DarkGray
    }
} else {
    Write-Host "Кластеры остановлены, данные на месте." -ForegroundColor Green
    Write-Host "Поднять заново: .\build.ps1" -ForegroundColor DarkGray
}
