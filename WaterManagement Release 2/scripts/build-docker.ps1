param(
    [Parameter(Position=0)]
    [ValidateSet('all','pc1','pc2')]
    [string]$PC = 'all'
)
$ErrorActionPreference = 'Stop'
$ROOT = Split-Path -Parent $PSScriptRoot
if (-not (Get-Command docker.exe -ErrorAction SilentlyContinue)) { throw 'Instala Docker Desktop y abrelo.' }
if ($env:DOCKER_HOST -and $env:DOCKER_HOST -notlike 'npipe:*') { throw 'DOCKER_HOST no es local. No se modificara un Docker remoto.' }
$endpoint = & docker context inspect --format '{{.Endpoints.docker.Host}}'
if ($LASTEXITCODE -ne 0 -or "$endpoint" -notlike 'npipe:*') { throw 'Selecciona un contexto local de Docker Desktop (desktop-linux o default).' }
$os = & docker info --format '{{.OSType}}'
if ($LASTEXITCODE -ne 0 -or "$os" -ne 'linux') { throw 'Docker Desktop debe estar iniciado en modo Linux containers.' }
function Build-Image([string]$Tag,[string]$Dockerfile,[string]$Context) {
    Write-Host "Construyendo $Tag ..." -ForegroundColor Cyan
    & docker build -f $Dockerfile -t $Tag $Context
    if ($LASTEXITCODE -ne 0) { throw "Fallo al construir $Tag." }
}
if ($PC -in @('all','pc1')) {
    Build-Image 'wm-lab-fo:local' (Join-Path $ROOT 'WM_FO\Dockerfile') $ROOT
    $weather = Join-Path $ROOT 'WM_W'
    Build-Image 'wm-lab-weather:local' (Join-Path $weather 'Dockerfile') $weather
}
if ($PC -in @('all','pc2')) {
    Build-Image 'wm-lab-ws:local' (Join-Path $ROOT 'WM_WS\Dockerfile') $ROOT
}
Write-Host 'Imagenes locales construidas. AWS no se ha modificado.' -ForegroundColor Green
