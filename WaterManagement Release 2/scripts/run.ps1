param(
    [Parameter(Mandatory=$true, Position=0)]
    [ValidateSet("central", "central-vnc", "fo", "fo-aws", "ws-mon", "ws-mon-aws", "ws-eng", "wm-w-aws", "api-central", "front")]
    [string]$Module,
    [Parameter(Position=1, ValueFromRemainingArguments)]
    [string[]]$RestArgs = @()
)

$ROOT = Split-Path -Parent $PSScriptRoot
$java = "C:\Program Files\Java\jdk-23\bin\java.exe"
if (-not (Test-Path $java)) { $java = "java" }
$CP = "$ROOT\lib\jackson-databind-2.18.3.jar;$ROOT\lib\jackson-core-2.18.3.jar;$ROOT\lib\jackson-annotations-2.18.3.jar;$ROOT\lib\kafka-clients-3.9.1.jar;$ROOT\lib\sqlite-jdbc-3.53.4.0.jar;$ROOT\lib\slf4j-api-1.7.36.jar;$ROOT\lib\slf4j-simple-1.7.36.jar"
$AWS_HOST = if ($env:WM_AWS_HOST) { $env:WM_AWS_HOST } else { "13.50.182.141" }
$AWS_KEY = if ($env:WM_AWS_SSH_KEY) { $env:WM_AWS_SSH_KEY } else { Join-Path $env:USERPROFILE "Downloads\watermanagement-key.pem" }

function Test-LocalPort([int]$Port) {
    $client = [System.Net.Sockets.TcpClient]::new()
    try { $client.Connect("127.0.0.1", $Port); return $true }
    catch { return $false }
    finally { $client.Dispose() }
}

function Get-LocalPortOwner([int]$Port) {
    try {
        $connections = Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction Stop
        $names = @()
        foreach ($connection in $connections) {
            $process = Get-Process -Id $connection.OwningProcess -ErrorAction SilentlyContinue
            if ($process) { $names += $process.ProcessName }
        }
        return (($names | Select-Object -Unique) -join ",")
    } catch { return "" }
}

function Ensure-WsAwsTunnel {
    $centralReady = Test-LocalPort 5000
    $registryReady = Test-LocalPort 8443
    if ($centralReady -and $registryReady) {
        $centralOwner = Get-LocalPortOwner 5000
        $registryOwner = Get-LocalPortOwner 8443
        if ($centralOwner -eq "ssh" -and $registryOwner -eq "ssh") {
            Write-Host "Túnel SSH a Central (5000) y Registry (8443) ya disponible."
            return
        }
        throw "Los puertos locales 5000/8443 ya están ocupados, pero no parecen pertenecer a un túnel SSH (procesos: '$centralOwner' y '$registryOwner'). Cierra esos servicios y vuelve a ejecutar."
    }
    if ($centralReady -or $registryReady) {
        throw "El puerto local 5000 o 8443 está ocupado y falta el otro. Cierra el servicio que ocupa el puerto y vuelve a ejecutar."
    }
    if (-not (Test-Path -LiteralPath $AWS_KEY)) {
        throw "No encuentro la clave SSH '$AWS_KEY'. Define WM_AWS_SSH_KEY con la ruta correcta."
    }
    $ssh = Get-Command ssh.exe -ErrorAction SilentlyContinue
    if (-not $ssh) { throw "No encuentro ssh.exe. Activa el cliente OpenSSH de Windows." }

    $argLine = "-N -o ExitOnForwardFailure=yes -i `"$AWS_KEY`" -L 5000:127.0.0.1:5000 -L 8443:127.0.0.1:8443 ubuntu@$AWS_HOST"
    $tunnel = Start-Process -FilePath $ssh.Source -ArgumentList $argLine -PassThru -WindowStyle Normal
    Write-Host "SSH iniciado en otra ventana (PID $($tunnel.Id)). Si pregunta por la huella del servidor, confirma allí."

    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Seconds 1
        if ($tunnel.HasExited) { throw "SSH terminó con código $($tunnel.ExitCode). Revisa la ventana SSH, la huella del servidor y la clave '$AWS_KEY'." }
        if ((Test-LocalPort 5000) -and (Test-LocalPort 8443)) {
            Write-Host "Túnel listo: localhost:5000 -> Central AWS; localhost:8443 -> Registry AWS."
            return
        }
    }
    throw "SSH no abrió los puertos 5000 y 8443 en 30 segundos. Revisa la ventana SSH para ver el error exacto."
}

function Ensure-WmWAwsTunnel {
    $weatherReady = Test-LocalPort 8080
    if ($weatherReady) {
        $weatherOwner = Get-LocalPortOwner 8080
        if ($weatherOwner -eq "ssh") {
            Write-Host "Túnel SSH a API_Central (8080) ya disponible."
            return
        }
        throw "El puerto local 8080 ya está ocupado por '$weatherOwner', no por un túnel SSH. Cierra ese servicio y vuelve a ejecutar."
    }
    if (-not (Test-Path -LiteralPath $AWS_KEY)) {
        throw "No encuentro la clave SSH '$AWS_KEY'. Define WM_AWS_SSH_KEY con la ruta correcta."
    }
    $ssh = Get-Command ssh.exe -ErrorAction SilentlyContinue
    if (-not $ssh) { throw "No encuentro ssh.exe. Activa el cliente OpenSSH de Windows." }

    $argLine = "-N -o ExitOnForwardFailure=yes -i `"$AWS_KEY`" -L 8080:127.0.0.1:8080 ubuntu@$AWS_HOST"
    $tunnel = Start-Process -FilePath $ssh.Source -ArgumentList $argLine -PassThru -WindowStyle Normal
    Write-Host "SSH iniciado en otra ventana (PID $($tunnel.Id)); déjala abierta mientras WM_W usa la API de AWS."
    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Seconds 1
        if ($tunnel.HasExited) { throw "SSH terminó con código $($tunnel.ExitCode). Revisa la ventana SSH, la huella del servidor y la clave '$AWS_KEY'." }
        if (Test-LocalPort 8080) {
            Write-Host "Túnel listo: localhost:8080 -> API_Central de AWS."
            return
        }
    }
    throw "SSH no abrió localhost:8080 en 30 segundos. Revisa la ventana SSH para ver el error exacto."
}
function Find-Keytool {
    $candidates = @()
    if ($env:JAVA_HOME) { $candidates += (Join-Path $env:JAVA_HOME "bin\keytool.exe") }
    foreach ($commandName in @("java.exe", "javac.exe", "keytool.exe")) {
        $command = Get-Command $commandName -ErrorAction SilentlyContinue
        if ($command -and $command.Source) {
            $candidates += (Join-Path (Split-Path -Parent $command.Source) "keytool.exe")
        }
    }
    $candidates += "C:\Program Files\Java\jdk-23\bin\keytool.exe"
    foreach ($candidate in ($candidates | Select-Object -Unique)) {
        if (Test-Path -LiteralPath $candidate) { return $candidate }
    }
    throw "No encuentro keytool.exe. Instala un JDK (no basta con Java Runtime) o define JAVA_HOME apuntando a la carpeta del JDK."
}

function Configure-RegistryTrust {
    $keytool = Find-Keytool
    $certFile = Join-Path $env:TEMP "wm-registry.cer"
    $trustStore = Join-Path $env:USERPROFILE ".wm-registry-trust.p12"
    $tcp = [System.Net.Sockets.TcpClient]::new("localhost", 8443)
    $callback = [System.Net.Security.RemoteCertificateValidationCallback]{
        param($sender, $certificate, $chain, $errors)
        return $true
    }
    $ssl = [System.Net.Security.SslStream]::new($tcp.GetStream(), $false, $callback)
    try {
        $ssl.AuthenticateAsClient("localhost")
        if (-not $ssl.RemoteCertificate) { throw "El Registry no presentó un certificado TLS." }
        $cert = [System.Security.Cryptography.X509Certificates.X509Certificate2]::new($ssl.RemoteCertificate)
        [System.IO.File]::WriteAllBytes($certFile, $cert.Export([System.Security.Cryptography.X509Certificates.X509ContentType]::Cert))
    } catch {
        throw "No pude leer el certificado de localhost:8443. Comprueba que el túnel SSH está abierto. Detalle: $($_.Exception.Message)"
    } finally {
        $ssl.Dispose()
        $tcp.Dispose()
    }

    if (Test-Path -LiteralPath $trustStore) {
        $null = & $keytool -delete -alias wm-registry -keystore $trustStore -storetype PKCS12 -storepass changeit 2>&1
    }
    $importOutput = & $keytool -importcert -noprompt -alias wm-registry -file $certFile -keystore $trustStore -storetype PKCS12 -storepass changeit 2>&1
    $importExitCode = $LASTEXITCODE
    if ($importExitCode -ne 0) {
        $detail = ($importOutput | Out-String).Trim()
        throw "keytool no pudo importar el certificado '$certFile' usando '$keytool'. Detalle: $detail"
    }
    $env:JAVA_TOOL_OPTIONS = "-Djavax.net.ssl.trustStore=$trustStore -Djavax.net.ssl.trustStorePassword=changeit"
    Write-Host "Certificado Registry importado. keytool: $keytool"
}

switch ($Module) {
    "central-vnc" {
        $port = 5901
        if ($RestArgs.Count -gt 1 -or ($RestArgs.Count -eq 1 -and
                (-not [int]::TryParse($RestArgs[0], [ref]$port) -or $port -lt 1 -or $port -gt 65535))) {
            throw "Uso: central-vnc [puerto local entre 1 y 65535]"
        }
        if (-not (Test-Path -LiteralPath $AWS_KEY -PathType Leaf)) {
            throw "No encuentro la clave SSH '$AWS_KEY'. Define WM_AWS_SSH_KEY con la ruta correcta."
        }
        $ssh = Get-Command ssh.exe -ErrorAction Stop
        Write-Host "Conecta TigerVNC a localhost::$port y deja esta consola abierta."
        & $ssh.Source -N -L "${port}:localhost:5901" -i $AWS_KEY "ubuntu@$AWS_HOST"
        if ($LASTEXITCODE -ne 0) { throw "SSH terminó con código $LASTEXITCODE." }
    }
    "central" {
        $javaArgs = @("-cp", "$ROOT\WM_Central\out;$CP", "ServidorCentral") + $RestArgs
        & $java @javaArgs
    }
    "fo" {
        $javaArgs = @("-cp", "$ROOT\WM_FO\out;$CP", "WM_FO") + $RestArgs
        & $java @javaArgs
    }
    "fo-aws" {
        $idOperario = if ($RestArgs.Count -ge 3) { $RestArgs[2] } elseif ($RestArgs.Count -ge 1) { $RestArgs[0] } else { "1" }
        $javaArgs = @("-cp", "$ROOT\WM_FO\out;$CP", "WM_FO", $AWS_HOST, "19092", $idOperario)
        & $java @javaArgs
    }
    "ws-mon" {
        $javaArgs = @("-cp", "$ROOT\WM_WS\bin", "WM_WS_M") + $RestArgs
        & $java @javaArgs
    }
    "ws-mon-aws" {
        if ($RestArgs.Count -lt 6) {
            throw "Uso AWS: ws-mon-aws <puertoMotor> <ipCentral-ignorada> <puertoCentral-ignorado> <idWS> <ubicacion> <caudalLMin> [intervaloMs]"
        }
        Ensure-WsAwsTunnel
        Configure-RegistryTrust
        $interval = if ($RestArgs.Count -ge 7) { $RestArgs[6] } else { "1000" }
        $javaArgs = @("-cp", "$ROOT\WM_WS\bin", "WM_WS_M", $RestArgs[0], "localhost", "5000", $RestArgs[3], $RestArgs[4], $RestArgs[5], $interval, "https://localhost:8443")
        & $java @javaArgs
    }
    "ws-eng" {
        $javaArgs = @("-cp", "$ROOT\WM_WS\bin", "WM_WS_E") + $RestArgs
        & $java @javaArgs
    }
    "wm-w-aws" {
        $wmWDir = Join-Path $ROOT "WM_W"
        $jarPath = Join-Path $wmWDir "target\wm-weather-1.0.0.jar"
        $pomPath = Join-Path $wmWDir "pom.xml"
        $sourceDir = Join-Path $wmWDir "src"
        $needsBuild = -not (Test-Path -LiteralPath $jarPath)
        if (-not $needsBuild) {
            $jarTime = (Get-Item -LiteralPath $jarPath).LastWriteTimeUtc
            $newerSource = Get-ChildItem -LiteralPath $sourceDir -File -Recurse | Where-Object { $_.LastWriteTimeUtc -gt $jarTime } | Select-Object -First 1
            if ($newerSource) { $needsBuild = $true }
            if ((Get-Item -LiteralPath $pomPath).LastWriteTimeUtc -gt $jarTime) { $needsBuild = $true }
        }
        $weatherArgs = @("-jar", $jarPath)
        if ($needsBuild) {
            $javac = $null
            if ($java -ne "java") {
                $javac = Join-Path (Split-Path -Parent $java) "javac.exe"
            }
            if (-not $javac -or -not (Test-Path -LiteralPath $javac -PathType Leaf)) {
                $compiler = Get-Command javac.exe -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
                if ($compiler) {
                    $javac = $compiler.Source
                } elseif ($env:JAVA_HOME) {
                    $javac = Join-Path $env:JAVA_HOME "bin\javac.exe"
                }
            }
            if (-not $javac -or -not (Test-Path -LiteralPath $javac -PathType Leaf)) {
                throw "No encuentro javac.exe. Añade el JDK al PATH o configura JAVA_HOME."
            }

            $classesDir = Join-Path $wmWDir "target\windows-classes"
            $null = New-Item -ItemType Directory -Force -Path $classesDir
            $sources = @(Get-ChildItem -LiteralPath $sourceDir -Recurse -Filter "*.java" -File |
                ForEach-Object { $_.FullName })
            Write-Host "Compilando WM_W con el JDK..."
            & $javac --release 11 -encoding UTF-8 -cp $CP -d $classesDir @sources
            if ($LASTEXITCODE -ne 0) { throw "No se pudo compilar WM_W (código $LASTEXITCODE)." }

            $java = Join-Path (Split-Path -Parent $javac) "java.exe"
            $weatherArgs = @("-cp", "$classesDir;$CP", "WM_W")
        }

        Ensure-WmWAwsTunnel
        $env:WM_API_CENTRAL_URL = "http://localhost:8080"
        $env:WM_W_CITIES_FILE = Join-Path $wmWDir "config\cities.json"
        $env:WM_OPENWEATHER_KEY_FILE = Join-Path $wmWDir "config\openweather.key"
        Write-Host "API_Central: $env:WM_API_CENTRAL_URL (túnel a AWS)"
        Write-Host "Abriendo WM_W. Configura la clave de OpenWeather y las ciudades desde su ventana."
        & $java @weatherArgs
    }
    "api-central" {
        # api-central [puerto] [rutaBD]
        $puerto = if ($RestArgs.Count -ge 1) { $RestArgs[0] } else { "8080" }
        $bd = if ($RestArgs.Count -ge 2) { $RestArgs[1] } else { "$ROOT\database\watermanagement.db" }
        $javaArgs = @("-cp", "$ROOT\WM_API_Central\out;$CP", "ApiCentral", $puerto, $bd)
        & $java @javaArgs
    }
    "front" {
        # Requiere Node.js instalado y 'npm install' en WaterManagement Release 2/Front.
        Push-Location "$ROOT\Front"
        try { & node server.js @RestArgs } finally { Pop-Location }
    }
}
