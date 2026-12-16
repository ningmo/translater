param(
    [int]$Port = 5173,
    [string]$NodeExe = ""
)

# 启动前端开发服务器（需要 Node 18+）
$ErrorActionPreference = "Stop"
$frontend = Join-Path (Resolve-Path (Join-Path $PSScriptRoot "..")).Path "frontend"

if (-not $NodeExe) {
    # 动态扫描 nvm 安装的 Node 版本（NVM_HOME 与默认 APPDATA 位置），选 >= 18 的最高版本
    $searchDirs = @()
    if ($env:NVM_HOME) { $searchDirs += $env:NVM_HOME }
    $searchDirs += "$env:APPDATA\nvm"
    $nodeCandidates = @()
    foreach ($dir in ($searchDirs | Where-Object { $_ -and (Test-Path $_) } | Select-Object -Unique)) {
        $nodeCandidates += Get-ChildItem -Path $dir -Directory -Filter "v*" -ErrorAction SilentlyContinue |
            Where-Object { Test-Path (Join-Path $_.FullName "node.exe") } |
            ForEach-Object { [pscustomobject]@{ Dir = $_.FullName; Exe = (Join-Path $_.FullName "node.exe"); Version = $_.Name.TrimStart('v') } }
    }
    $selected = $nodeCandidates |
        Where-Object { [version]($_.Version -replace '^(\d+)\.(\d+).*$', '$1.$2') -ge [version]"18.0" } |
        Sort-Object { [version]($_.Version -replace '^(\d+)\.(\d+).*$', '$1.$2') } -Descending |
        Select-Object -First 1
    if ($selected) {
        $NodeExe = $selected.Exe
        # 将选中的 Node 目录前置到 PATH，使子进程（npm 等）也用该版本
        $env:PATH = $selected.Dir + ";" + $env:PATH
    } else {
        $NodeExe = (Get-Command node -ErrorAction SilentlyContinue).Source
        if (-not $NodeExe) { throw "未找到 Node 18+。请安装 Node 18 或更高版本（推荐使用 nvm 管理）。" }
        $nodeVersion = & $NodeExe -v
        if ([version]($nodeVersion.TrimStart('v') -replace '^(\d+)\.(\d+).*$', '$1.$2') -lt [version]"18.0") {
            throw "当前 Node 版本 $nodeVersion 低于 18，Vite 需要 Node 18+。请通过 nvm 安装更高版本。"
        }
    }
}

Write-Host "Node: $NodeExe ($(& $NodeExe -v))"
Write-Host "前端目录: $frontend"

# 启动前校验依赖是否已安装
$viteEntry = Join-Path $frontend "node_modules\vite\bin\vite.js"
if (-not (Test-Path $viteEntry)) {
    Write-Warning "未找到 vite（node_modules 未安装）。请先在 frontend 目录执行：npm install"
    exit 1
}

Set-Location $frontend
& $NodeExe $viteEntry --host 127.0.0.1 --port $Port
