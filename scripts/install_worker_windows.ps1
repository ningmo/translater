param(
    [string]$RepoPath = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path,
    [string]$ApiBase = "http://127.0.0.1:8000",
    [string]$WorkerId = "win-worker-1",
    [int]$Slots = 4,
    [string]$Cache = "$env:ProgramData\collector-platform\cache",
    [string]$Tags = "",
    [string]$Token = "",
    [string]$PythonExe = "",
    [switch]$InstallService,
    [string]$NssmPath = ""
)

$ErrorActionPreference = "Stop"
Write-Host "仓库目录：$RepoPath"
if (-not (Test-Path $RepoPath)) { throw "仓库目录不存在：$RepoPath" }

# nssm/pip 等原生命令调用后必须检查退出码
function Invoke-Checked {
    param([string]$Description, [scriptblock]$Command)
    & $Command
    if ($LASTEXITCODE -ne 0) { throw "$Description 失败（退出码 $LASTEXITCODE）" }
}

if (-not $PythonExe) {
    $candidates = @(
        (Join-Path $RepoPath ".venv\Scripts\python.exe"),
        "$env:LOCALAPPDATA\Programs\Python\Python312\python.exe",
        "$env:LOCALAPPDATA\Programs\Python\Python311\python.exe",
        "$env:ProgramFiles\Python312\python.exe"
    )
    $PythonExe = $candidates | Where-Object { Test-Path $_ } | Select-Object -First 1
    if (-not $PythonExe) { $PythonExe = (Get-Command python -ErrorAction Stop).Source }
}
Write-Host "Python：$PythonExe"

$venvPath = Join-Path $RepoPath ".venv"
if (-not (Test-Path $venvPath)) {
    Write-Host "创建虚拟环境..."
    Invoke-Checked "python -m venv" { & $PythonExe -m venv $venvPath }
}
$venvPython = Join-Path $venvPath "Scripts\python.exe"

Write-Host "安装依赖（首次可能需要几分钟）..."
Invoke-Checked "升级 pip" { & $venvPython -m pip install --quiet --upgrade pip }
# worker 不需要 backend 的依赖，只装 sdk / core / worker 三个包
Invoke-Checked "安装 sdk/core/worker" {
    & $venvPython -m pip install --quiet -e (Join-Path $RepoPath "sdk") -e (Join-Path $RepoPath "core") -e (Join-Path $RepoPath "worker")
}

New-Item -ItemType Directory -Force -Path $Cache | Out-Null

$workerExe = Join-Path $venvPath "Scripts\collector-worker.exe"
$arguments = @(
    "--api", "`"$ApiBase`"",
    "--id", "`"$WorkerId`"",
    "--slots", "$Slots",
    "--cache", "`"$Cache`""
)
if ($Tags) { $arguments += @("--tags", "`"$Tags`"") }
# Token 不拼进命令行参数（避免落日志/进程列表），通过服务环境变量注入
if ($Token) { $tokenEnvSpec = "COLLECTOR_WORKER_TOKEN=$Token" }

Write-Host "`nWorker 启动命令："
Write-Host "  `"$workerExe`" $($arguments -join ' ')"

if (-not $InstallService) {
    Write-Host "`n未指定 -InstallService，仅打印命令。"
    if ($Token) {
        Write-Host "Token 未拼入命令行，手动启动前请先执行：`$env:COLLECTOR_WORKER_TOKEN = '<你的Token>'"
    }
    Write-Host "手动启动：`n  & `"$workerExe`" $($arguments -join ' ')"
    exit 0
}

if (-not $NssmPath) {
    $nssm = Get-Command nssm.exe -ErrorAction SilentlyContinue
    if ($nssm) { $NssmPath = $nssm.Source }
}
if (-not $NssmPath -or -not (Test-Path $NssmPath)) {
    Write-Warning "未找到 NSSM。请从 https://nssm.cc/download 下载并把 nssm.exe 加入 PATH，或使用 -NssmPath 指定。"
    Write-Warning "也可以改用「任务计划程序」：程序 `"$workerExe`"，参数：$($arguments -join ' ')，触发器：开机时。"
    if ($Token) {
        Write-Warning "并设置环境变量 COLLECTOR_WORKER_TOKEN=<你的Token>。"
    }
    exit 1
}

$serviceName = "CollectorWorker-$WorkerId"
Write-Host "`n注册 Windows 服务：$serviceName"
if (Get-Service -Name $serviceName -ErrorAction SilentlyContinue) {
    Invoke-Checked "停止服务 $serviceName" { & $NssmPath stop $serviceName }
    Invoke-Checked "移除服务 $serviceName" { & $NssmPath remove $serviceName confirm }
}
Invoke-Checked "安装服务 $serviceName" { & $NssmPath install $serviceName $workerExe }
Invoke-Checked "设置服务参数" { & $NssmPath set $serviceName AppParameters ($arguments -join ' ') }
Invoke-Checked "设置服务目录" { & $NssmPath set $serviceName AppDirectory $RepoPath }
Invoke-Checked "设置自启动" { & $NssmPath set $serviceName Start SERVICE_AUTO_START }
if ($tokenEnvSpec) {
    Invoke-Checked "注入 Token 环境变量" { & $NssmPath set $serviceName AppEnvironmentExtra $tokenEnvSpec }
}
Invoke-Checked "设置 stdout 日志" { & $NssmPath set $serviceName AppStdout (Join-Path $Cache "worker-out.log") }
Invoke-Checked "设置 stderr 日志" { & $NssmPath set $serviceName AppStderr (Join-Path $Cache "worker-err.log") }
Invoke-Checked "启用日志轮转" { & $NssmPath set $serviceName AppRotateFiles 1 }
Invoke-Checked "启用在线轮转" { & $NssmPath set $serviceName AppRotateOnline 1 }
Invoke-Checked "设置轮转大小" { & $NssmPath set $serviceName AppRotateBytes 10485760 }
Invoke-Checked "启动服务" { & $NssmPath start $serviceName }

Write-Host "`n完成。查看状态：Get-Service $serviceName"
Write-Host "日志：$(Join-Path $Cache 'worker-err.log')"
