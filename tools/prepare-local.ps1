$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$localDirectory = Join-Path $projectRoot '.local'
$credentialFile = Join-Path $localDirectory 'credentials.ps1'
if (Test-Path -LiteralPath $credentialFile) {
    Write-Host '本机凭据文件已存在，不覆盖。'
    exit 0
}
New-Item -ItemType Directory -Path $localDirectory -Force | Out-Null
$randomBytes = New-Object byte[] 32
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($randomBytes)
$adminToken = ([System.BitConverter]::ToString($randomBytes)).Replace('-', '').ToLowerInvariant()
$rng.GetBytes($randomBytes)
$internalToken = ([System.BitConverter]::ToString($randomBytes)).Replace('-', '').ToLowerInvariant()
$rng.Dispose()
$lines = @(
    ('$env:SYNCHRON_ADMIN_TOKEN = ''{0}''' -f $adminToken)
    ('$env:SYNCHRON_INTERNAL_TOKEN = ''{0}''' -f $internalToken)
    '$env:SYNCHRON_NACOS_ADDR = ''127.0.0.1:8848'''
    '$env:SYNCHRON_DISCOVERY_IP = ''127.0.0.1'''
    '$env:SYNCHRON_ES_URI = ''http://127.0.0.1:9200'''
)
[System.IO.File]::WriteAllLines($credentialFile, $lines, [System.Text.UTF8Encoding]::new($false))
Write-Host ('已生成本机凭据模板：' + $credentialFile + '（不回显令牌）')
