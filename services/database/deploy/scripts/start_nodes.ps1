$env:PGBIN = "D:\Postgre\bin"
& "$env:PGBIN\pg_ctl.exe" -D C:\pgstand\shard1 -o "-p 5433" -l C:\pgstand\shard1.log -w start
& "$env:PGBIN\pg_ctl.exe" -D C:\pgstand\shard1-replica -o "-p 5434" -l C:\pgstand\replica1.log -w start
& "$env:PGBIN\pg_ctl.exe" -D C:\pgstand\shard2 -o "-p 6433" -l C:\pgstand\shard2.log -w start
& "$env:PGBIN\pg_ctl.exe" -D C:\pgstand\shard2-replica -o "-p 6434" -l C:\pgstand\replica2.log -w start
& "$env:PGBIN\pg_ctl.exe" -D C:\pgstand\shard3 -o "-p 7433" -l C:\pgstand\shard3.log -w start
& "$env:PGBIN\pg_ctl.exe" -D C:\pgstand\shard3-replica -o "-p 7434" -l C:\pgstand\replica3.log -w start

# zc184bktiHQO5437 postgre pass