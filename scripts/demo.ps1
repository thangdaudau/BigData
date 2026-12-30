#requires -Version 5.1
<#
Demo hệ thống trên máy cá nhân với 20% khách hàng.

  .\scripts\demo.ps1            Bật demo: khôi phục bản đã chuẩn bị rồi phát tiếp từ ngày 63
  .\scripts\demo.ps1 -Prepare   Chuẩn bị (một lần): nạp sẵn 63 ngày, huấn luyện mô hình, lưu lại
  .\scripts\demo.ps1 -Stop      Tắt demo, xóa container và volume của demo

Cửa sổ chạy script in số sự kiện đã gửi vào Kafka. Ctrl+C để dừng: script tự tắt mọi thứ.
#>
param([switch]$Prepare, [switch]$Stop)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.Encoding]::UTF8
$root = Split-Path $PSScriptRoot
Set-Location $root

$firstDay = 63          # các ngày 0-62 nạp sẵn, ngày 62 là một ngày huấn luyện
$days = 98              # phát đến hết ngày 97: hơn 2 giờ
$snapshot = 'data/demo/snapshot'
$state = 'data/replay/demo.json'
$volumes = 'minio-data', 'mongo-data'
$dashboard = 'http://localhost:8501'

Get-Content scripts/demo.env | Where-Object { $_ -match '^[A-Z_]+=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    Set-Item "env:$k" $v
}
$env:PYTHONUTF8 = 1
$env:PYTHONUNBUFFERED = 1

function Invoke-Native([string]$What, [scriptblock]$Command) {
    & $Command
    if ($LASTEXITCODE -ne 0) { throw "$What lỗi (mã $LASTEXITCODE)" }
}

function Invoke-Compose {
    $files = '--project-directory', '.', '--env-file', 'scripts/demo.env',
        '-f', 'docker-compose.yml', '-f', 'scripts/demo.compose.yml'
    $rest = $args
    Invoke-Native "docker compose $rest" { docker compose --progress quiet @files @rest }
}

function Wait-Until([string]$What, [int]$Seconds, [scriptblock]$Test) {
    Write-Host "Chờ $What..."
    $end = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $end) {
        try { if (& $Test) { return } } catch { Write-Verbose "$_" }
        Start-Sleep 2
    }
    throw "Quá $Seconds giây mà chưa có: $What"
}

function Get-Page([string]$Url) {
    (Invoke-WebRequest $Url -UseBasicParsing -TimeoutSec 5).Content
}

function Start-Docker {
    cmd /c 'docker desktop status >nul 2>&1'
    if ($LASTEXITCODE -ne 0) {
        Write-Host 'Bật Docker Desktop...'
        Invoke-Native 'docker desktop start' { docker desktop start }
    }
    $free = (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB
    if ($free -lt 3) {
        Write-Warning ('RAM chỉ còn trống {0:N1} GB: đóng trình duyệt và ứng dụng khác trước khi chạy' -f $free)
    }
}

function Invoke-Prepare {
    # Volume của một lượt demo chưa tắt sạch không dùng để chuẩn bị được
    if (docker ps -aq --filter 'name=^kafka$') { Invoke-Compose down -v }
    Write-Host 'Lấy mẫu 20% khách...'
    Invoke-Native 'Lấy mẫu' { uv run python scripts/demo_sample.py --days $days }
    Invoke-Compose build spark-master
    Invoke-Compose up -d minio minio-init mongo spark-master
    Write-Host "Nạp sẵn $firstDay ngày và huấn luyện (bị ngắt thì chạy lại, làm tiếp từ chỗ dừng)..."
    Invoke-Native 'Chuẩn bị' {
        docker exec -e 'SPARK_MASTER_URL=local[2]' spark-master /opt/spark/bin/spark-submit `
            --driver-memory 1200m --conf spark.log.level=ERROR `
            /opt/spark/apps/scripts/demo_prepare.py --day $firstDay
    }
    # Dừng hẳn rồi mới chép, để file của MongoDB và MinIO nhất quán
    Invoke-Compose stop
    New-Item -ItemType Directory -Force $snapshot | Out-Null
    foreach ($v in $volumes) {
        Invoke-Native "Lưu $v" {
            docker run --rm -v "fraud-demo_${v}:/v:ro" -v "${root}/${snapshot}:/out" `
                --entrypoint tar mongo:7.0.14 -czf "/out/$v.tgz" -C /v .
        }
    }
    Invoke-Compose down -v
    Write-Host 'Đã chuẩn bị xong. Bật demo: .\scripts\demo.ps1'
}

function Invoke-Demo {
    foreach ($v in $volumes) {
        if (-not (Test-Path "$snapshot/$v.tgz")) { throw 'Chưa chuẩn bị: chạy .\scripts\demo.ps1 -Prepare' }
    }
    $web = $null
    try {
        Invoke-Compose down -v
        Remove-Item $state -ErrorAction SilentlyContinue
        Invoke-Compose create kafka minio mongo spark-master spark-worker
        Write-Host 'Khôi phục dữ liệu đã chuẩn bị...'
        foreach ($v in $volumes) {
            Invoke-Native "Khôi phục $v" {
                docker run --rm -v "fraud-demo_${v}:/v" -v "${root}/${snapshot}:/in:ro" `
                    --entrypoint tar mongo:7.0.14 -xzf "/in/$v.tgz" -C /v
            }
        }
        Invoke-Compose up -d --wait kafka minio mongo spark-master spark-worker
        Invoke-Native 'Tạo topic' { uv run python -m fraud_lambda.replay.producer --create-topics }

        docker exec -d spark-master sh -c ('/opt/spark/bin/spark-submit --conf spark.driver.memory=700m ' +
            '--conf spark.executor.memory=512m --conf spark.cores.max=1 ' +
            '/opt/spark/apps/src/fraud_lambda/jobs/stream.py > /tmp/stream.log 2>&1')
        # Demo dùng mô hình đã huấn luyện sẵn, không huấn luyện lại
        docker exec -d -e TRAIN_FIRST_DAY=1000 spark-master sh -c `
            'python3 -m fraud_lambda.orchestrator > /tmp/orchestrator.log 2>&1'
        $web = Start-Process uv -NoNewWindow -PassThru -RedirectStandardOutput "$env:TEMP\demo-dashboard.log" `
            -RedirectStandardError "$env:TEMP\demo-dashboard.err" -ArgumentList (
            'run --group dashboard streamlit run src/fraud_lambda/dashboard/app.py --server.headless true ' +
            '--server.address localhost --server.port 8501 --browser.gatherUsageStats false')

        Wait-Until 'Spark đọc Kafka' 180 { (Get-Page 'http://localhost:4040/StreamingQuery/') -match '>speed<' }
        Wait-Until 'dashboard' 60 { (Get-Page "$dashboard/_stcore/health") -match 'ok' }
        Start-Process $dashboard
        Write-Host "Dashboard: $dashboard   Spark: http://localhost:8080   Dừng: Ctrl+C" -ForegroundColor Green
        Invoke-Native 'Bộ phát' {
            uv run python -m fraud_lambda.replay.producer --prepared data/demo `
                --first-day $firstDay --days $days --state $state
        }
    }
    finally {
        Write-Host 'Đang tắt demo...'
        if ($web) { cmd /c "taskkill /T /F /PID $($web.Id) >nul 2>&1" }
        Invoke-Compose down -v
    }
}

if ($Stop) { Invoke-Compose down -v; return }
Start-Docker
if ($Prepare) { Invoke-Prepare } else { Invoke-Demo }
