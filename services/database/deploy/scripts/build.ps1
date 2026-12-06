# build.ps1 — поднять стенд целиком: шард1 (5433/5434) + шард2 (6433/6434)
#              + Analytics DB (analytics_dev на инстансе 5432, если он запущен).
#
# Использование (обычный PowerShell, НЕ от администратора):
#   cd services\database\deploy\scripts
#   Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass   # если блокирует
#   .\build.ps1
#
# Идемпотентен: существующие каталоги не пересоздаются (initdb/basebackup
# пропускаются), настройки и схема применяются только когда их ещё нет.
# Путь к PostgreSQL: -PGBIN 'D:\Postgre\bin' | переменная PGBIN | D:\Postgre\bin.

param(
    [string]$PGBIN = "",
    [switch]$Shard3
)

$ErrorActionPreference = "Stop"
chcp 65001 | Out-Null

# ---------- где наш PostgreSQL ----------
if (-not $PGBIN) { $PGBIN = $env:PGBIN }
if (-not $PGBIN) { $PGBIN = "D:\Postgre\bin" }
if (-not (Test-Path "$PGBIN\pg_ctl.exe")) {
    Write-Host "Не найден pg_ctl в $PGBIN" -ForegroundColor Red
    Write-Host "Укажи путь: .\build.ps1 -PGBIN 'D:\Postgre\bin'" -ForegroundColor Yellow
    exit 1
}

$ROOT = "C:\pgstand"

# ---------- шарды стенда ----------
$SHARDS = @(
    @{ Name = "shard1"; MasterPort = 5433; ReplicaPort = 5434;
       MasterDir = "$ROOT\shard1"; ReplicaDir = "$ROOT\shard1-replica"; Log = "shard1" },
    @{ Name = "shard2"; MasterPort = 6433; ReplicaPort = 6434;
       MasterDir = "$ROOT\shard2"; ReplicaDir = "$ROOT\shard2-replica"; Log = "shard2" }
)

# Третий шард для демонстрации перераспределения (ТР): .\build.ps1 -Shard3
if ($Shard3) {
    $SHARDS += @{ Name = "shard3"; MasterPort = 7433; ReplicaPort = 7434;
                  MasterDir = "$ROOT\shard3"; ReplicaDir = "$ROOT\shard3-replica"; Log = "shard3" }
    Write-Host "режим -Shard3: добавлен шард3 (7433/7434)" -ForegroundColor Cyan
}

$ANALYTICS_PORT = 5432
$ANALYTICS_DB   = "analytics_dev"

function Assert-Last([string]$what) {
    if ($LASTEXITCODE -ne 0) {
        Write-Host "ОШИБКА: $what (код $LASTEXITCODE)" -ForegroundColor Red
        exit 1
    }
}

function Stop-IfRunning([string]$dir) {
    if (Test-Path "$dir\postmaster.pid") {
        Write-Host "  останавливаю запущенный кластер $dir" -ForegroundColor Yellow
        & "$PGBIN\pg_ctl.exe" -D $dir -m fast stop
        Start-Sleep -Seconds 2
    }
}

function Set-Port([string]$confPath, [int]$port) {
    # port прописывается в postgresql.conf, чтобы обычный
    # `pg_ctl -D <dir> restart` работал без -o "-p ..."
    $lines = @(Get-Content $confPath)
    $found = $false
    $new = foreach ($l in $lines) {
        if ($l -match '^\s*port\s*=') { $found = $true; "port = $port" }
        else { $l }
    }
    if (-not $found) { $new = @($new) + @("", "port = $port") }
    [System.IO.File]::WriteAllLines($confPath, @($new))   # UTF-8 без BOM
}

function Build-Shard($s) {
    $mp = $s.MasterPort
    $rp = $s.ReplicaPort
    Write-Host "`n=== $($s.Name): мастер :$mp, реплика :$rp ===" -ForegroundColor Cyan

    # ---------- 1. мастер ----------
    if (-not (Test-Path "$($s.MasterDir)\PG_VERSION")) {
        Write-Host "[1] initdb -> $($s.MasterDir)" -ForegroundColor Cyan
        & "$PGBIN\initdb.exe" -D $s.MasterDir -U postgres --auth=trust --encoding=UTF8 --locale=C
        Assert-Last "initdb $($s.Name)"
    } else {
        Write-Host "[1] каталог мастера есть — initdb пропускаю" -ForegroundColor DarkGray
        Stop-IfRunning $s.MasterDir
    }

    Set-Port "$($s.MasterDir)\postgresql.conf" $mp

    Write-Host "[2] старт мастера :$mp" -ForegroundColor Cyan
    & "$PGBIN\pg_ctl.exe" -D $s.MasterDir -o "-p $mp" -l "$ROOT\$($s.Log).log" -w start
    Assert-Last "pg_ctl start $($s.Name)"

    # ---------- 2. схема (один раз) — ДО включения синхронности! ----------
    # Порядок критичен: synchronous_standby_names='replica_1' + remote_apply
    # БЕЗ подключённой реплики заставляют каждый commit ждать вечно —
    # первый CREATE TABLE завис бы. PGOPTIONS страхует и повторный запуск
    # на уже сконфигурированном узле (напр. shard3 после неудачного прогона).
    $hasTable = & "$PGBIN\psql.exe" -h localhost -p $mp -U postgres -d postgres `
        -tAc "select to_regclass('operation_key');"
    if (-not $hasTable) {
        $schema = Join-Path $PSScriptRoot "..\..\schema.sql"
        Write-Host "[3] накатываю services\database\schema.sql" -ForegroundColor Cyan
        $env:PGOPTIONS = "-c synchronous_commit=local"
        & "$PGBIN\psql.exe" -h localhost -p $mp -U postgres -d postgres -q `
            -v ON_ERROR_STOP=1 -f (Resolve-Path $schema)
        $env:PGOPTIONS = $null
        Assert-Last "schema.sql ($($s.Name))"
    } else {
        Write-Host "[3] схема уже накатана — пропускаю" -ForegroundColor DarkGray
    }

    # ---------- 3. настройки репликации ----------
    # КАЖДАЯ команда отдельным -c: пачка в одном -c даёт
    # "ALTER SYSTEM cannot run inside a transaction block".
    Write-Host "[4] alter system (каждая настройка отдельным -c)" -ForegroundColor Cyan
    foreach ($g in @(
        "alter system set wal_level = 'replica';",
        "alter system set max_wal_senders = 10;",
        "alter system set wal_keep_size = '256MB';",
        "alter system set synchronous_standby_names = 'replica_1';",
        "alter system set synchronous_commit = 'remote_apply';"
    )) {
        & "$PGBIN\psql.exe" -h localhost -p $mp -U postgres -d postgres -q -c $g
        Assert-Last "alter system ($($s.Name)): $g"
    }
    # wal_level требует рестарта — после него перечитаем и sync-настройки
    & "$PGBIN\pg_ctl.exe" -D $s.MasterDir -o "-p $mp" -l "$ROOT\$($s.Log).log" -w restart
    Assert-Last "pg_ctl restart $($s.Name)"

    # ---------- 4. реплика ----------
    if (-not (Test-Path "$($s.ReplicaDir)\PG_VERSION")) {
        Write-Host "[5] pg_basebackup -> $($s.ReplicaDir)" -ForegroundColor Cyan
        & "$PGBIN\pg_basebackup.exe" -h localhost -p $mp -U postgres `
            -D $s.ReplicaDir -R -X stream -C -S replica_1
        Assert-Last "pg_basebackup $($s.Name)"
    } else {
        Write-Host "[5] каталог реплики есть — basebackup пропускаю" -ForegroundColor DarkGray
        Stop-IfRunning $s.ReplicaDir
    }

    # ФИКС application_name: без него walreceiver представляется как
    # 'walreceiver', synchronous_standby_names='replica_1' не совпадает -> async.
    $auto = "$($s.ReplicaDir)\postgresql.auto.conf"
    if (Test-Path $auto) {
        $lines = @(Get-Content $auto)
        $changed = $false
        $new = foreach ($l in $lines) {
            if ($l -match '^\s*primary_conninfo\s*=' -and $l -notmatch 'application_name') {
                $changed = $true
                $l -replace "'\s*$", " application_name=replica_1'"
            } else { $l }
        }
        if ($changed) {
            [System.IO.File]::WriteAllLines($auto, @($new))
            Write-Host "      application_name=replica_1 дописан в postgresql.auto.conf" -ForegroundColor DarkGray
        }
    }

    Set-Port "$($s.ReplicaDir)\postgresql.conf" $rp

    Write-Host "[6] старт реплики :$rp" -ForegroundColor Cyan
    & "$PGBIN\pg_ctl.exe" -D $s.ReplicaDir -o "-p $rp" -l "$ROOT\$($s.Log)-replica.log" -w start
    Assert-Last "pg_ctl start replica $($s.Name)"
    Start-Sleep -Seconds 2

    # ---------- 5. проверка ----------
    Write-Host "Проверка $($s.Name):" -ForegroundColor Green
    & "$PGBIN\psql.exe" -h localhost -p $mp -U postgres -d postgres -c `
        "select application_name, sync_state, state from pg_stat_replication;"
    & "$PGBIN\psql.exe" -h localhost -p $rp -U postgres -d postgres -c `
        "select pg_is_in_recovery() as is_replica;"
}

# ================= шарды =================
foreach ($s in $SHARDS) { Build-Shard $s }

# ================= Analytics DB =================
# Отдельная база (не шард) в дев-инстансе 5432 — по services/database/README.md.
# Если инстанс не запущен — просто пропускаем, стенд от этого не страдает.
Write-Host "`n=== Analytics DB (:$ANALYTICS_PORT) ===" -ForegroundColor Cyan
& "$PGBIN\pg_isready.exe" -h 127.0.0.1 -p $ANALYTICS_PORT -q | Out-Null
if ($LASTEXITCODE -eq 0) {
    $db = & "$PGBIN\psql.exe" -h localhost -p $ANALYTICS_PORT -U postgres -d postgres `
        -tAc "select 1 from pg_database where datname = '$ANALYTICS_DB';"
    if (-not $db) {
        & "$PGBIN\psql.exe" -h localhost -p $ANALYTICS_PORT -U postgres -d postgres `
            -c "create database $ANALYTICS_DB;"
        Assert-Last "create database $ANALYTICS_DB"
    }
    $tbl = & "$PGBIN\psql.exe" -h localhost -p $ANALYTICS_PORT -U postgres -d $ANALYTICS_DB `
        -tAc "select to_regclass('processed_event');"
    if (-not $tbl) {
        $aschema = Join-Path $PSScriptRoot "..\..\analytics_schema.sql"
        & "$PGBIN\psql.exe" -h localhost -p $ANALYTICS_PORT -U postgres -d $ANALYTICS_DB -q `
            -v ON_ERROR_STOP=1 -f (Resolve-Path $aschema)
        Assert-Last "analytics_schema.sql"
    }
    Write-Host "$ANALYTICS_DB готов: processed_event + delivery_history" -ForegroundColor Green
} else {
    Write-Host "инстанс :$ANALYTICS_PORT не отвечает — analytics_dev пропущен" -ForegroundColor Yellow
    Write-Host "(дев-база не запущена; подними её или создай базу позже по README)" -ForegroundColor Yellow
}

# ================= итог =================
Write-Host "`nСтенд поднят:" -ForegroundColor Green
Write-Host "  shard1: мастер :5433, реплика :5434   (C:\pgstand\shard1[-replica])"
Write-Host "  shard2: мастер :6433, реплика :6434   (C:\pgstand\shard2[-replica])"
Write-Host "  analytics_dev :5432 (если инстанс запущен)"
Write-Host "Остановить: .\reset.ps1   |   Снести всё: .\reset.ps1 -Wipe" -ForegroundColor DarkGray
