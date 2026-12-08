param(
    [int]$Port = 5173,
    [string]$NodeExe = ""
)

# 启动前端开发服务器（需要 Node 18+；本机默认 node 是 v14，因此优先使用 nvm 中的 v22）
$ErrorActionPreference = "Stop"
$frontend = Join-Path (Resolve-Path (Join-Path $PSScriptRoot "..")).Path "frontend"

if (-not $NodeExe) {
    $candidates = @(
        "$env:APPDATA\nvm\v22.22.1\node.exe",
        "$env:APPDATA\nvm\v20.19.5\node.exe"
    )
    $NodeExe = $candidates | Where-Object { Test-Path $_ } | Select-Object -First 1
    if (-not $NodeExe) { $NodeExe = (Get-Command node -ErrorAction Stop).Source }
}

Write-Host "Node: $NodeExe ($(& $NodeExe -v))"
Write-Host "前端目录: $frontend"
Set-Location $frontend
& $NodeExe (Join-Path $frontend "node_modules\vite\bin\vite.js") --host 127.0.0.1 --port $Port
