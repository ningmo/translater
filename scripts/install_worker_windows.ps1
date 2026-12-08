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
    & $PythonExe -m venv $venvPath
}
$venvPython = Join-Path $venvPath "Scripts\python.exe"

Write-Host "安装依赖（首次可能需要几分钟）..."
& $venvPython -m pip install --quiet --upgrade pip
& $venvPython -m pip install --quiet -r (Join-Path $RepoPath "backend\requirements.txt")
& $venvPython -m pip install --quiet -e (Join-Path $RepoPath "sdk") -e (Join-Path $RepoPath "core") -e (Join-Path $RepoPath "worker")

New-Item -ItemType Directory -Force -Path $Cache | Out-Null

$workerExe = Join-Path $venvPath "Scripts\collector-worker.exe"
$arguments = @(
    "--api", $ApiBase,
    "--id", $WorkerId,
    "--slots", "$Slots",
    "--cache", $Cache
)
if ($Tags) { $arguments += @("--tags", $Tags) }
if ($Token) { $arguments += @("--token", $Token) }

Write-Host "`nWorker 启动命令："
Write-Host "  `"$workerExe`" $($arguments -join ' ')"

if (-not $InstallService) {
    Write-Host "`n未指定 -InstallService，仅打印命令。"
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
    exit 1
}

$serviceName = "CollectorWorker-$WorkerId"
Write-Host "`n注册 Windows 服务：$serviceName"
if (Get-Service -Name $serviceName -ErrorAction SilentlyContinue) {
    & $NssmPath stop $serviceName | Out-Null
    & $NssmPath remove $serviceName confirm | Out-Null
}
& $NssmPath install $serviceName $workerExe
& $NssmPath set $serviceName AppParameters ($arguments -join ' ')
& $NssmPath set $serviceName AppDirectory $RepoPath
& $NssmPath set $serviceName Start SERVICE_AUTO_START
& $NssmPath set $serviceName AppStdout (Join-Path $Cache "worker-out.log")
& $NssmPath set $serviceName AppStderr (Join-Path $Cache "worker-err.log")
& $NssmPath set $serviceName AppRotateFiles 1
& $NssmPath set $serviceName AppRotateOnline 1
& $NssmPath set $serviceName AppRotateBytes 10485760
& $NssmPath start $serviceName

Write-Host "`n完成。查看状态：Get-Service $serviceName"
Write-Host "日志：$(Join-Path $Cache 'worker-err.log')"