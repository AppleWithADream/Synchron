<#
.SYNOPSIS
启动一个 Synchron 应用；在当前窗口运行，按 Ctrl+C 正常关闭。
.DESCRIPTION
使用项目本地凭据与临时目录，不修改系统环境，不自动执行 SQL 或启动采集。
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('schedule', 'pipeline', 'query', 'gateway')]
    [string]$Service,

    [ValidateSet('scaffold', 'connectivity', 'local')]
    [string]$Profile = 'local'
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$credentialFile = Join-Path $projectRoot '.local\credentials.ps1'
if (-not (Test-Path -LiteralPath $credentialFile)) {
    throw '请先在项目根目录执行 .\tools\prepare-local.ps1 生成本机凭据。'
}
. $credentialFile

$javaFile = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin\java.exe' } else { 'java.exe' }
$jarFile = Join-Path $projectRoot "synchron-$Service\target\synchron-$Service-0.1.0-SNAPSHOT.jar"
if (-not (Test-Path -LiteralPath $jarFile)) {
    throw '未找到应用 jar，请先在项目根目录完成 Maven 构建。'
}
$tempDirectory = Join-Path $projectRoot '.local\tmp'
New-Item -ItemType Directory -Path $tempDirectory -Force | Out-Null

Push-Location -LiteralPath $projectRoot
try {
    Write-Host "正在启动 synchron-$Service，配置档 $Profile；按 Ctrl+C 关闭。"
    & $javaFile '-Xms32m' '-Xmx256m' '-Dfile.encoding=UTF-8' "-Djdk.net.unixdomain.tmpdir=$tempDirectory" '-jar' $jarFile "--spring.profiles.active=$Profile"
    $synchronJavaExit = $LASTEXITCODE
}
finally {
    Pop-Location
}
exit $synchronJavaExit
