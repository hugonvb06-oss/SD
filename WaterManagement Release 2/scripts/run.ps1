param(
    [Parameter(Mandatory=$true, Position=0)]
    [ValidateSet("central", "fo", "fo-aws", "ws-mon", "ws-mon-aws", "ws-eng", "api-central", "front")]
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

function Ensure-WsAwsTunnel {
    $centralReady = Test-LocalPort 5000
    $registryReady = Test-LocalPort 8443
    if ($centralReady -and $registryReady) {
        Write-Host "Túnel local a Central (5000) y Registry (8443) ya disponible."
        return
    }
    if ($centralReady -or $registryReady) {
        throw "El puerto local 5000 o 8443 ya está ocupado, pero no están los dos túneles. Cierra el servicio que ocupa el puerto y vuelve a ejecutar."
    }
    if (-not (Test-Path -LiteralPath $AWS_KEY)) {
        throw "No encuentro la clave SSH '$AWS_KEY'. Define WM_AWS_SSH_KEY con la ruta correcta."
    }
    $ssh = Get-Command ssh.exe -ErrorAction SilentlyContinue
    if (-not $ssh) { throw "No encuentro ssh.exe. Activa el cliente OpenSSH de Windows." }

    $argLine = "-N -o ExitOnForwardFailure=yes -i `"$AWS_KEY`" -L 5000:127.0.0.1:5000 -L 8443:127.0.0.1:8443 ubuntu@$AWS_HOST"
    $tunnel = Start-Process -FilePath $ssh.Source -ArgumentList $argLine -PassThru -WindowStyle Normal
    Write-Host "Túnel SSH abierto en otra ventana (PID $($tunnel.Id)); déjala abierta mientras uses WM_WS_M."

    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Seconds 1
        if ($tunnel.HasExited) { throw "SSH terminó con código $($tunnel.ExitCode). Revisa la ventana del túnel y la clave." }
        if ((Test-LocalPort 5000) -and (Test-LocalPort 8443)) { return }
    }
    throw "No se abrieron los puertos del túnel. Revisa la ventana SSH (puede pedir confirmar la huella del servidor) y vuelve a ejecutar."
}

function Configure-RegistryTrust {
    $keytool = Join-Path $env:JAVA_HOME "bin\keytool.exe"
    if (-not (Test-Path -LiteralPath $keytool)) { $keytool = "C:\Program Files\Java\jdk-23\bin\keytool.exe" }
    if (-not (Test-Path -LiteralPath $keytool)) {
        $keytoolCommand = Get-Command keytool.exe -ErrorAction SilentlyContinue
        if (-not $keytoolCommand) { throw "No encuentro keytool.exe. Instala un JDK y vuelve a ejecutar." }
        $keytool = $keytoolCommand.Source
    }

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
    } finally {
        $ssl.Dispose()
        $tcp.Dispose()
    }

    if (Test-Path -LiteralPath $trustStore) {
        & $keytool -delete -alias wm-registry -keystore $trustStore -storetype PKCS12 -storepass changeit 2>$null
    }
    & $keytool -importcert -noprompt -alias wm-registry -file $certFile -keystore $trustStore -storetype PKCS12 -storepass changeit
    if ($LASTEXITCODE -ne 0) { throw "keytool no pudo importar el certificado del Registry." }
    $env:JAVA_TOOL_OPTIONS = "-Djavax.net.ssl.trustStore=$trustStore -Djavax.net.ssl.trustStorePassword=changeit"
    Write-Host "Certificado del Registry configurado para Java en el perfil de este usuario."
}

switch ($Module) {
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
