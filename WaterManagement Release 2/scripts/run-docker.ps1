param(
    [Parameter(Mandatory=$true,Position=0)]
    [ValidateSet('fo-aws','wm-w-aws','ws-eng','ws-mon-aws','central-vnc','check')]
    [string]$Module,
    [Parameter(Position=1,ValueFromRemainingArguments=$true)]
    [string[]]$RestArgs = @()
)
$ErrorActionPreference = 'Stop'
$ROOT = Split-Path -Parent $PSScriptRoot
$AWS_HOST = if ($env:WM_AWS_HOST) { $env:WM_AWS_HOST } else { '13.50.182.141' }
$AWS_KEY = if ($env:WM_AWS_SSH_KEY) { $env:WM_AWS_SSH_KEY } else { Join-Path $env:USERPROFILE 'Downloads\watermanagement-key.pem' }
$AWS_USER = if ($env:WM_AWS_USER) { $env:WM_AWS_USER } else { 'ubuntu' }
$STATE = Join-Path $env:LOCALAPPDATA 'WaterManagementDocker'
$DOCKER_NETWORK = 'wm-lab-net'
if ($AWS_HOST -notmatch '^[A-Za-z0-9][A-Za-z0-9.-]*$' -or $AWS_USER -notmatch '^[A-Za-z0-9_][A-Za-z0-9_.-]*$') { throw 'Host o usuario SSH no valido.' }
$null = New-Item -ItemType Directory -Force -Path $STATE
function Check-Docker {
    if (-not (Get-Command docker.exe -ErrorAction SilentlyContinue)) { throw 'Instala y abre Docker Desktop.' }
    if ($env:DOCKER_HOST -and $env:DOCKER_HOST -notlike 'npipe:*') { throw 'DOCKER_HOST no es local.' }
    $endpoint = & docker context inspect --format '{{.Endpoints.docker.Host}}'
    if ($LASTEXITCODE -ne 0 -or "$endpoint" -notlike 'npipe:*') { throw 'Selecciona un contexto local de Docker Desktop.' }
    $os = & docker info --format '{{.OSType}}'
    if ($LASTEXITCODE -ne 0 -or "$os" -ne 'linux') { throw 'Abre Docker Desktop en modo Linux containers.' }
}
function Require-Image([string]$Image) {
    & docker image inspect $Image --format '{{.Id}}' | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "No existe $Image. Ejecuta build-docker.ps1 primero." }
}
function Ensure-DockerNetwork {
    # No uses `network inspect` para comprobar una red ausente: PowerShell 7 puede
    # convertir el stderr esperado de Docker en una excepción antes de crearla.
    $networkNames = @(& docker network ls --format '{{.Name}}')
    if ($LASTEXITCODE -ne 0) { throw 'No se pudieron consultar las redes Docker.' }
    if ($networkNames -notcontains $DOCKER_NETWORK) {
        & docker network create $DOCKER_NETWORK | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "No se pudo crear la red Docker $DOCKER_NETWORK." }
        Write-Host "Red Docker creada: $DOCKER_NETWORK"
    }
}
function Require-SSH {
    if (-not (Test-Path -LiteralPath $AWS_KEY -PathType Leaf)) { throw 'No encuentro la clave PEM. Define WM_AWS_SSH_KEY con su ruta.' }
    if (-not (Get-Command ssh.exe -ErrorAction SilentlyContinue)) { throw 'No encuentro el cliente OpenSSH de Windows.' }
}
function PositiveInt([string]$Value,[string]$Label,[int]$Max=2147483647) {
    $n = 0
    if (-not [int]::TryParse($Value,[ref]$n) -or $n -lt 1 -or $n -gt $Max) { throw "$Label no valido: $Value" }
    return $n
}
function Test-Port([int]$Port) {
    $tcp = [System.Net.Sockets.TcpClient]::new()
    try { $tcp.Connect('127.0.0.1',$Port); return $true }
    catch { return $false }
    finally { $tcp.Dispose() }
}
function Ensure-Tunnel([int]$Port) {
    Require-SSH
    if (Test-Port $Port) {
        $listeners = @(Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)
        $owners = @($listeners | ForEach-Object { Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue } | Select-Object -ExpandProperty ProcessName -Unique)
        if ($owners.Count -eq 1 -and $owners[0] -eq 'ssh') {
            Write-Host "Reutilizando SSH en puerto $Port. Comprueba que apunta a $AWS_HOST."
            return
        }
        throw "El puerto $Port esta ocupado por otro servicio. No se usara una Central local."
    }
    $ssh = (Get-Command ssh.exe).Source
    $forward = "127.0.0.1:${Port}:localhost:${Port}"
    $line = "-N -o StrictHostKeyChecking=yes -o ExitOnForwardFailure=yes -o ServerAliveInterval=20 -o ServerAliveCountMax=3 -i `"$AWS_KEY`" -L $forward $AWS_USER@$AWS_HOST"
    $proc = Start-Process -FilePath $ssh -ArgumentList $line -PassThru -WindowStyle Normal
    for ($i=0; $i -lt 30; $i++) {
        Start-Sleep -Seconds 1
        if ($proc.HasExited) { throw 'SSH ha terminado. Revisa la clave, IP y huella de AWS. Si es el primer acceso, verifica la huella y conecta manualmente antes.' }
        if (Test-Port $Port) { Write-Host "Tunel SSH activo: localhost:$Port -> AWS:$Port"; return }
    }
    throw "No se abrio el tunel $Port. Revisa la ventana SSH."
}
function Check-ContainerPort([string]$Image,[int]$Port) {
    # Prueba TCP desde el propio contenedor, no solo desde Windows.
    & docker run --rm --network $DOCKER_NETWORK --entrypoint bash $Image -c "timeout 5 bash -c '</dev/tcp/host.docker.internal/$Port'"
    if ($LASTEXITCODE -ne 0) { throw "Docker no alcanza host.docker.internal:$Port. Comprueba el tunel SSH y la conectividad Docker hacia el host." }
}
function Ensure-XServer {
    if (-not (Test-Port 6000)) {
        throw 'No hay un servidor X de Windows escuchando en el puerto 6000. Inicia VcXsrv (XLaunch) en modo Multiple windows, activa TCP y Disable access control, y permite la conexión local de Docker en el firewall.'
    }
}
function New-StateDir([string]$Name) {
    $dir = Join-Path $STATE $Name
    $null = New-Item -ItemType Directory -Force -Path $dir
    return $dir
}
function Copy-IfMissing([string]$Source,[string]$Destination) {
    if ((Test-Path -LiteralPath $Source -PathType Leaf) -and -not (Test-Path -LiteralPath $Destination)) {
        Copy-Item -LiteralPath $Source -Destination $Destination
    }
}
function Get-RegistryTrust {
    # Recupera el certificado PUBLICO por el tunel SSH autenticado.
    # No copia la clave PEM de AWS ni el keystore privado del Registry al contenedor.
    $dir = New-StateDir 'registry-trust'
    $certFile = Join-Path $dir 'registry.cer'
    $trustFile = Join-Path $dir 'registry-trust.p12'
    $tcp = [System.Net.Sockets.TcpClient]::new('127.0.0.1',8443)
    $callback = [System.Net.Security.RemoteCertificateValidationCallback]{ param($s,$c,$chain,$errors) return $true }
    $ssl = [System.Net.Security.SslStream]::new($tcp.GetStream(),$false,$callback)
    try {
        $ssl.AuthenticateAsClient('localhost')
        if (-not $ssl.RemoteCertificate) { throw 'Registry no presento certificado.' }
        $cert = [System.Security.Cryptography.X509Certificates.X509Certificate2]::new($ssl.RemoteCertificate)
        try { [System.IO.File]::WriteAllBytes($certFile,$cert.Export([System.Security.Cryptography.X509Certificates.X509ContentType]::Cert)) }
        finally { $cert.Dispose() }
    } finally { $ssl.Dispose(); $tcp.Dispose() }
    # Se reconstruye solo el truststore Docker independiente del de Java.
    $hashFile = Join-Path $dir 'certificate.sha256'
    $hash = (Get-FileHash -LiteralPath $certFile -Algorithm SHA256).Hash
    $oldHash = if (Test-Path -LiteralPath $hashFile) { (Get-Content -LiteralPath $hashFile -Raw).Trim() } else { '' }
    if ($hash -ne $oldHash -or -not (Test-Path -LiteralPath $trustFile)) {
        $tempStore = Join-Path $dir 'registry-new.p12'
        if (Test-Path -LiteralPath $tempStore) { Remove-Item -LiteralPath $tempStore -Force }
        & docker run --rm --network none --mount "type=bind,source=$dir,target=/trust" --entrypoint keytool wm-lab-ws:local -importcert -noprompt -alias wm-registry -file /trust/registry.cer -keystore /trust/registry-new.p12 -storetype PKCS12 -storepass changeit
        # keytool escribe mensajes propios por stderr, no son necesariamente errores.
        if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $tempStore)) { throw 'No se pudo crear el truststore Docker.' }
        Move-Item -LiteralPath $tempStore -Destination $trustFile -Force
        Set-Content -LiteralPath $hashFile -Value $hash -Encoding ASCII
    }
    return $trustFile
}
function Run-Container([string[]]$DockerArgs) {
    & docker @DockerArgs
    if ($LASTEXITCODE -ne 0 -and $LASTEXITCODE -ne 130) { throw "Docker termino con codigo $LASTEXITCODE." }
}
if ($Module -eq 'central-vnc') {
    Require-SSH
    $port = if ($RestArgs.Count) { PositiveInt $RestArgs[0] 'Puerto VNC' 65535 } else { 5901 }
    Write-Host "Conecta TigerVNC a localhost::$port. La Central sigue ejecutandose en AWS."
    & ssh.exe -N -o StrictHostKeyChecking=yes -o ExitOnForwardFailure=yes -i $AWS_KEY -L "127.0.0.1:${port}:localhost:5901" "$AWS_USER@$AWS_HOST"
    if ($LASTEXITCODE -ne 0) { throw 'No se pudo establecer VNC.' }
    return
}
Check-Docker
switch ($Module) {
    'check' {
        & docker version
        if ($LASTEXITCODE -ne 0) { throw 'Docker no responde.' }
        & docker image ls --filter 'reference=wm-lab-*'
        & docker ps --filter 'name=wm-lab-'
    }
    'fo-aws' {
        Require-Image 'wm-lab-fo:local'
        Ensure-XServer
        $id = if ($RestArgs.Count -ge 3) { PositiveInt $RestArgs[2] 'ID operario' } elseif ($RestArgs.Count -eq 1) { PositiveInt $RestArgs[0] 'ID operario' } elseif ($RestArgs.Count -eq 0) { 1 } else { throw 'Uso: fo-aws [idOperario]' }
        $dir = New-StateDir "fo-$id"
        Copy-IfMissing (Join-Path $ROOT "data\fo_$id.pendientes") (Join-Path $dir "fo_$id.pendientes")
        # Kafka anuncia su IP publica igual que en run.ps1. No se crea un Kafka local.
        Run-Container @('run','--rm','-it','--name',"wm-lab-fo-$id",'--mount',"type=bind,source=$dir,target=/data",'-e','WM_FO_STATE_DIR=/data','-e','WM_GUI=true','-e','DISPLAY=host.docker.internal:0.0','-e',"WM_KAFKA_HOST=$AWS_HOST",'-e','WM_KAFKA_PORT=19092','-e',"WM_FO_ID=$id",'wm-lab-fo:local')
    }
    'wm-w-aws' {
        Require-Image 'wm-lab-weather:local'
        Ensure-XServer
        Ensure-DockerNetwork
        Ensure-Tunnel 8080
        Check-ContainerPort 'wm-lab-weather:local' 8080
        $config = Join-Path $ROOT 'WM_W\config'
        if (-not (Test-Path -LiteralPath $config -PathType Container)) { throw 'No existe WM_W/config.' }
        $argsDocker = @('run','--rm','-it','--name','wm-lab-weather','--network',$DOCKER_NETWORK,'--mount',"type=bind,source=$config,target=/app/config",'-e','WM_GUI=true','-e','DISPLAY=host.docker.internal:0.0','-e','TZ=Europe/Madrid','-e','JAVA_TOOL_OPTIONS=-Duser.timezone=Europe/Madrid','-e','WM_API_CENTRAL_URL=http://host.docker.internal:8080','-e','WM_API_CENTRAL_ALERT_PATH=/api/alerta','-e','WM_WEATHER_INTERVAL_MS=4000','-e','WM_W_CITIES_FILE=/app/config/cities.json','-e','WM_OPENWEATHER_KEY_FILE=/app/config/openweather.key')
        # El fichero de clave o la opcion 6 evitan incrustar secretos en el codigo.
        if ($env:WM_OPENWEATHER_API_KEY) { $argsDocker += @('-e','WM_OPENWEATHER_API_KEY') }
        $argsDocker += 'wm-lab-weather:local'
        Run-Container $argsDocker
    }
    'ws-eng' {
        Require-Image 'wm-lab-ws:local'
        Ensure-XServer
        Ensure-DockerNetwork
        if ($RestArgs.Count -lt 2 -or $RestArgs.Count -gt 3) { throw 'Uso: ws-eng localhost <puertoMotor> [dirEstadoOriginal]' }
        if ($RestArgs[0] -notin @('localhost','127.0.0.1')) { throw 'Este modo requiere motor y monitor en el mismo PC.' }
        $port = PositiveInt $RestArgs[1] 'Puerto motor' 65535
        $dir = New-StateDir "engine-$port"
        # No modifica el estado del lanzador Java. Copia inicial de los ficheros existentes.
        if ($RestArgs.Count -ge 3) {
            $source = if ([System.IO.Path]::IsPathRooted($RestArgs[2])) { $RestArgs[2] } else { Join-Path $ROOT $RestArgs[2] }
            if (Test-Path -LiteralPath $source -PathType Container) {
                Get-ChildItem -LiteralPath $source -Filter 'ws_*.state' -File | ForEach-Object { Copy-IfMissing $_.FullName (Join-Path $dir $_.Name) }
            }
        }
        Run-Container @('run','--rm','-it','--name',"wm-lab-engine-$port",'--network',$DOCKER_NETWORK,'--mount',"type=bind,source=$dir,target=/data",'-e','WM_GUI=true','-e','DISPLAY=host.docker.internal:0.0','--entrypoint','java','wm-lab-ws:local','-cp','/app/bin','WM_WS_E',"wm-lab-monitor-$port","$port",'/data')
    }
    'ws-mon-aws' {
        Require-Image 'wm-lab-ws:local'
        Ensure-XServer
        Ensure-DockerNetwork
        if ($RestArgs.Count -lt 6 -or $RestArgs.Count -gt 7) { throw 'Uso: ws-mon-aws <puertoMotor> localhost 5000 <idWS> <ubicacion> <caudal> [intervaloMs]' }
        $port = PositiveInt $RestArgs[0] 'Puerto motor' 65535
        if ($port -in @(5000,8080,8443,19092,5901)) { throw 'Elige otro puerto para el motor (por ejemplo 16000).' }
        $id = PositiveInt $RestArgs[3] 'ID WS'
        $interval = if ($RestArgs.Count -eq 7) { PositiveInt $RestArgs[6] 'Intervalo' } else { 1000 }
        if ($interval -lt 250 -or [string]::IsNullOrWhiteSpace($RestArgs[4])) { throw 'Intervalo o ubicacion no validos.' }
        $flow = 0.0
        if (-not [double]::TryParse($RestArgs[5].Replace(',','.'),[System.Globalization.NumberStyles]::Float,[System.Globalization.CultureInfo]::InvariantCulture,[ref]$flow) -or [double]::IsNaN($flow) -or [double]::IsInfinity($flow) -or $flow -le 0) { throw 'Caudal no valido.' }
        Ensure-Tunnel 5000
        Ensure-Tunnel 8443
        $trust = Get-RegistryTrust
        $dir = New-StateDir "monitor-$id"
        Copy-IfMissing (Join-Path $ROOT "data\ws_$id.cred") (Join-Path $dir "ws_$id.cred")
        # Usa variables de entorno para conservar espacios en ubicaciones y no depender del entrypoint .sh.
        $env:WM_WS_LOCATION = $RestArgs[4]
        Run-Container @('run','--rm','-it','--name',"wm-lab-monitor-$id",'--network',$DOCKER_NETWORK,'--network-alias',"wm-lab-monitor-$port",'--mount',"type=bind,source=$dir,target=/data",'--mount',"type=bind,source=$trust,target=/trust/registry-trust.p12,readonly",'-e','WM_GUI=true','-e','DISPLAY=host.docker.internal:0.0','-e','WM_MOTOR_BIND=0.0.0.0','-e',"WM_MONITOR_PORT=$port",'-e','WM_CENTRAL_HOST=host.docker.internal','-e','WM_CENTRAL_PORT=5000','-e','WM_REGISTRY_URL=https://host.docker.internal:8443','-e',"WM_WS_ID=$id",'-e','WM_WS_LOCATION','-e',"WM_WS_FLOW=$($flow.ToString([System.Globalization.CultureInfo]::InvariantCulture))",'-e',"WM_STATUS_INTERVAL_MS=$interval",'-e','WM_WS_STATE_DIR=/data','-e','WM_AUTO_REGISTER=true','-e','JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStore=/trust/registry-trust.p12 -Djavax.net.ssl.trustStorePassword=changeit','--entrypoint','java','wm-lab-ws:local','-cp','/app/bin','WM_WS_M')
    }
}
