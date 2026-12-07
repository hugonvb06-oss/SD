import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import javax.swing.SwingUtilities;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.Locale;
import java.util.Properties;
import java.util.Scanner;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * WM_WS_M - Monitor de una estación WS (Release 2).
 *
 * Responsabilidades:
 *  - Conectarse por HTTPS a WM_Registry para darse de alta (PUT /api/registry/ws/{id}),
 *    obtener su credencial de acceso y guardarla en disco, o darse de baja (DELETE).
 *  - Autenticarse contra WM_Central sin exponer en claro los datos de identificación
 *    (cifra AUTH#id#ubicacion#caudal con la clave derivada del hash SHA-256 de la
 *    credencial emitida por WM_Registry) y recibir la clave simétrica AES-256 única.
 *  - Entregar la clave simétrica al motor (WM_WS_E) y cifrar con AES-256-GCM todas
 *    las tramas intercambiadas con WM_Central y con WM_WS_E.
 *  - Si WM_Central revoca/restaura las claves de esta WS (KEY_REVOKED), la estación
 *    queda fuera de servicio y espera a que el usuario pulse la opción de reautenticar
 *    en el menú/GUI para obtener una nueva clave simétrica.
 */
public final class WM_WS_M {

    private static final int TIMEOUT_CONEXION_CENTRAL_MS = 5_000;
    private static final int TIMEOUT_LECTURA_CENTRAL_MS = 8_000;
    private static final long MOTOR_OBSOLETO_MS = 3_500L;
    private static final long SONDEO_MOTOR_MS = 700L;

    private final int puertoMotor;
    private final String ipCentral;
    private final int puertoCentral;
    private final int idWs;
    private final String ubicacion;
    private final double caudalNominal;
    private final long intervaloEstadoMs;
    private final String urlRegistry;
    private final Path ficheroCredencial;

    private final EnlaceMotor motor;

    private volatile boolean ejecutando = true;
    private volatile boolean centralConectada;
    private volatile String ultimoAckCentral = "";

    // Seguridad Release 2.
    private volatile String credencialRegistry = "";
    private volatile String claveSimetrica = "";
    private volatile boolean requiereReautenticacion;
    private volatile String mensajeSeguridad = "Sin autenticar";

    private Socket socketCentral;
    private InputStream entradaCentral;
    private OutputStream salidaCentral;

    private volatile String ultimaLineaEstado = "";
    private volatile String ultimoEstadoCentral = "";

    private WM_WS_M(int puertoMotor, String ipCentral, int puertoCentral, int idWs,
                    String ubicacion, double caudalNominal, long intervaloEstadoMs,
                    String urlRegistry, String dirEstado) {
        this.puertoMotor = puertoMotor;
        this.ipCentral = ipCentral;
        this.puertoCentral = puertoCentral;
        this.idWs = idWs;
        this.ubicacion = ubicacion;
        this.caudalNominal = caudalNominal;
        this.intervaloEstadoMs = Math.max(250L, intervaloEstadoMs);
        this.urlRegistry = urlRegistry.endsWith("/") ? urlRegistry.substring(0, urlRegistry.length() - 1) : urlRegistry;
        this.ficheroCredencial = Paths.get(dirEstado, "ws_" + idWs + ".cred");
        this.motor = new EnlaceMotor(this, puertoMotor);
        cargarCredencialDisco();
    }

    public static void main(String[] args) {
        Parametros p;
        try {
            p = Parametros.cargar(args);
        } catch (IllegalArgumentException e) {
            System.err.println("Error de configuración: " + e.getMessage());
            System.err.println("Uso: java WM_WS_M <puertoMotor> <ipCentral> <puertoCentral> <idWS> <ubicacion> <caudalLMin> [intervaloMs] [urlRegistry]");
            System.err.println("También se admiten WM_MONITOR_PORT, WM_CENTRAL_HOST, WM_CENTRAL_PORT,");
            System.err.println("WM_WS_ID, WM_WS_LOCATION, WM_WS_FLOW, WM_STATUS_INTERVAL_MS y WM_REGISTRY_URL.");
            System.exit(2);
            return;
        }

        WM_WS_M monitor = new WM_WS_M(p.puertoMotor, p.ipCentral, p.puertoCentral, p.idWs,
                p.ubicacion, p.caudal, p.intervaloMs, p.urlRegistry, p.dirEstado);
        Runtime.getRuntime().addShutdownHook(new Thread(monitor::detener, "wm-ws-monitor-shutdown"));

        boolean graphical = false;
        if (UiSupport.guiEnabled()) {
            try {
                SwingUtilities.invokeAndWait(() -> new WSMonitorFrame(monitor).setVisible(true));
                graphical = true;
            } catch (Throwable t) {
                System.err.println("No se pudo iniciar la interfaz gráfica del monitor: "
                        + t.getMessage() + ". Se usará la consola.");
            }
        }
        monitor.iniciar(!graphical);
    }

    private void iniciar(boolean conConsola) {
        System.out.println("=================================================");
        System.out.println(" WM_WS_M - MONITOR DE ESTACIÓN (RELEASE 2)");
        System.out.println("=================================================");
        System.out.println("WS ID ...........: " + idWs);
        System.out.println("Ubicación .......: " + ubicacion);
        System.out.println("Caudal nominal ..: " + fmt(caudalNominal) + " L/min");
        System.out.println("Motor escuchando : puerto " + puertoMotor);
        System.out.println("WM_Central ......: " + ipCentral + ":" + puertoCentral);
        System.out.println("WM_Registry .....: " + urlRegistry);
        System.out.println("Credencial local : " + (tieneCredencial() ? "CARGADA" : "NO REGISTRADA (use opción 6)"));
        System.out.println("=================================================");

        motor.start();
        if (conConsola) iniciarConsola();

        // Si se solicita auto-registro por entorno (útil en despliegues automatizados/Docker)
        if (!tieneCredencial() && Boolean.parseBoolean(Parametros.env("WM_AUTO_REGISTER", "false"))) {
            registrarEnRegistry();
        }

        long siguiente = System.currentTimeMillis();
        while (ejecutando) {
            try {
                if (requiereReautenticacion) {
                    cerrarSocketCentral();
                } else if (!tieneCredencial()) {
                    mensajeSeguridad = "Sin credencial: registre la WS en WM_Registry (opción 6)";
                    cerrarSocketCentral();
                } else {
                    if (socketCentral == null || socketCentral.isClosed()) {
                        if (!conectarYAutenticar()) {
                            if (ejecutando) dormir(2_500L);
                            continue;
                        }
                    }
                    enviarEstadoCentral();
                }
            } catch (Exception e) {
                desconectarCentral("Imposible conectar con WM_Central: " + mensajeCorto(e));
            }

            imprimirEstado();
            siguiente += intervaloEstadoMs;
            long espera = siguiente - System.currentTimeMillis();
            if (espera < 0) {
                siguiente = System.currentTimeMillis();
                espera = 0;
            }
            dormir(espera);
        }
        detener();
    }

    // ---------------------------------------------------------------- WM_Registry (HTTPS)

    public boolean tieneCredencial() {
        return credencialRegistry != null && !credencialRegistry.trim().isEmpty();
    }

    private void cargarCredencialDisco() {
        String envCred = System.getenv("WM_WS_CREDENTIAL");
        if (envCred != null && !envCred.trim().isEmpty()) {
            credencialRegistry = envCred.trim();
            mensajeSeguridad = "Credencial cargada por entorno";
            return;
        }
        if (!Files.isRegularFile(ficheroCredencial)) return;
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(ficheroCredencial)) {
            p.load(in);
            String c = p.getProperty("credential", "").trim();
            if (!c.isEmpty()) {
                credencialRegistry = c;
                mensajeSeguridad = "Credencial cargada de disco";
            }
        } catch (Exception e) {
            System.err.println("[REGISTRY] No se pudo leer " + ficheroCredencial + ": " + mensajeCorto(e));
        }
    }

    private void guardarCredencialDisco(String credencial) {
        try {
            if (ficheroCredencial.getParent() != null) Files.createDirectories(ficheroCredencial.getParent());
            Properties p = new Properties();
            p.setProperty("wsId", Integer.toString(idWs));
            p.setProperty("location", ubicacion);
            p.setProperty("credential", credencial == null ? "" : credencial);
            try (OutputStream out = Files.newOutputStream(ficheroCredencial)) {
                p.store(out, "Credencial de WM_Registry para WS " + idWs);
            }
        } catch (Exception e) {
            System.err.println("[REGISTRY] No se pudo guardar la credencial en disco: " + mensajeCorto(e));
        }
    }

    /**
     * Se conecta por HTTPS a WM_Registry (PUT /api/registry/ws/{id}), registra la WS y
     * guarda la credencial devuelta para autenticarse ante WM_Central.
     */
    public synchronized String registrarEnRegistry() {
        String endpoint = urlRegistry + "/api/registry/ws/" + idWs;
        String cuerpo = "{\"location\":\"" + escaparJson(ubicacion) + "\"}";
        try {
            RespuestaHttp resp = peticionHttps("PUT", endpoint, cuerpo);
            if (resp.codigo != 200 && resp.codigo != 201) {
                String err = extraerCampoJson(resp.cuerpo, "error");
                String msg = "WM_Registry respondió HTTP " + resp.codigo + (err != null ? ": " + err : "");
                mensajeSeguridad = msg;
                System.err.println("[REGISTRY] " + msg);
                return msg;
            }
            String cred = extraerCampoJson(resp.cuerpo, "credential");
            if (cred == null || cred.trim().isEmpty()) {
                String msg = "WM_Registry no devolvió el campo 'credential'.";
                mensajeSeguridad = msg;
                return msg;
            }
            this.credencialRegistry = cred.trim();
            this.requiereReautenticacion = false;
            this.claveSimetrica = "";
            guardarCredencialDisco(this.credencialRegistry);
            cerrarSocketCentral();
            mensajeSeguridad = "Alta en WM_Registry completada; credencial recibida por HTTPS.";
            System.out.println("[REGISTRY] " + mensajeSeguridad + " (token=" + acortarToken(this.credencialRegistry) + ")");
            return null;
        } catch (Exception e) {
            String msg = "WM_Registry no responde (" + endpoint + "): " + mensajeCorto(e);
            mensajeSeguridad = msg;
            System.err.println("[REGISTRY] " + msg);
            return msg;
        }
    }

    /** Da de baja la estación en WM_Registry (DELETE /api/registry/ws/{id}). */
    public synchronized String darDeBajaEnRegistry() {
        String endpoint = urlRegistry + "/api/registry/ws/" + idWs;
        try {
            RespuestaHttp resp = peticionHttps("DELETE", endpoint, null);
            if (resp.codigo != 200 && resp.codigo != 204) {
                String err = extraerCampoJson(resp.cuerpo, "error");
                return "WM_Registry respondió HTTP " + resp.codigo + (err != null ? ": " + err : "");
            }
            this.credencialRegistry = "";
            this.claveSimetrica = "";
            this.requiereReautenticacion = false;
            try { Files.deleteIfExists(ficheroCredencial); } catch (IOException ignorada) { }
            cerrarSocketCentral();
            motor.actualizarClaveSimetrica("");
            mensajeSeguridad = "WS dada de baja en WM_Registry; credenciales eliminadas.";
            System.out.println("[REGISTRY] " + mensajeSeguridad);
            return null;
        } catch (Exception e) {
            String msg = "Error al dar de baja en WM_Registry: " + mensajeCorto(e);
            System.err.println("[REGISTRY] " + msg);
            return msg;
        }
    }

    /**
     * Fuerza una nueva autenticación contra WM_Central usando la credencial actual
     * (necesario cuando WM_Central revoca/restaura las claves de la WS).
     */
    public synchronized String reautenticarConCentral() {
        if (!tieneCredencial()) {
            return "No hay credencial local. Dé de alta la WS en WM_Registry primero.";
        }
        this.requiereReautenticacion = false;
        this.claveSimetrica = "";
        cerrarSocketCentral();
        mensajeSeguridad = "Reautenticando con WM_Central para obtener nueva clave simétrica...";
        System.out.println("[CENTRAL] " + mensajeSeguridad);
        return null;
    }

    // ---------------------------------------------------------------- Central (Sockets cifrados)

    private boolean conectarYAutenticar() {
        if (!tieneCredencial()) return false;
        Socket s = new Socket();
        try {
            s.connect(new InetSocketAddress(ipCentral, puertoCentral), TIMEOUT_CONEXION_CENTRAL_MS);
            s.setKeepAlive(true);
            s.setSoTimeout(TIMEOUT_LECTURA_CENTRAL_MS);
            InputStream in = new BufferedInputStream(s.getInputStream());
            OutputStream out = new BufferedOutputStream(s.getOutputStream());

            WireProtocol.enviarControl(out, WireProtocol.ENQ);
            int respuesta = leerControl(in, TIMEOUT_LECTURA_CENTRAL_MS);
            if (respuesta != WireProtocol.ACK) {
                throw new IOException("WM_Central no aceptó la petición de sesión (código " + respuesta + ")");
            }

            // Derivamos la clave de autenticación desde el SHA-256 de la credencial del Registry.
            // Así los datos de identificación viajan cifrados con AES-256-GCM y nunca en claro.
            String hashCredencial = WireProtocol.sha256Hex(credencialRegistry);
            String claveCredencial = WireProtocol.claveDesdeHexSha256(hashCredencial);

            String ubicacionCodificada = URLEncoder.encode(ubicacion, StandardCharsets.UTF_8.name());
            String payloadIdentificacion = "AUTH#" + idWs + "#" + ubicacionCodificada + "#" + fmt(caudalNominal);
            String identificacionCifrada = WireProtocol.cifrar(payloadIdentificacion, claveCredencial);

            WireProtocol.enviarTrama(out, "HELLO#" + idWs + "#" + identificacionCifrada);
            int ack = leerControl(in, TIMEOUT_LECTURA_CENTRAL_MS);
            if (ack != WireProtocol.ACK) throw new IOException("WM_Central no confirmó el HELLO (código " + ack + ")");

            String respuestaHello = WireProtocol.leerTrama(in);
            WireProtocol.enviarControl(out, WireProtocol.ACK);
            if (respuestaHello == null || !respuestaHello.startsWith("HELLO_OK#OK")) {
                String detalle = respuestaHello == null ? "Sin respuesta" : respuestaHello;
                mensajeSeguridad = "Autenticación denegada por WM_Central: " + detalle;
                System.err.println("[CENTRAL] " + mensajeSeguridad);
                s.close();
                // Si la credencial caducó o la WS no está dada de alta, y se activó el
                // registro automático, se reintenta el alta en WM_Registry.
                if ((detalle.contains("TOKEN_CADUCADO") || detalle.contains("WS_NO_REGISTRADA_EN_REGISTRY"))
                        && Boolean.parseBoolean(Parametros.env("WM_AUTO_REGISTER", "false"))) {
                    System.err.println("[CENTRAL] Credencial caducada o inexistente; reintentando alta en WM_Registry...");
                    registrarEnRegistry();
                }
                return false;
            }

            // Extraemos y desciframos la clave simétrica única devuelta por WM_Central:
            // HELLO_OK#OK#WS_<id>_REGISTRADA#ENC#<iv>#<ciphertext>
            int idxEnc = respuestaHello.indexOf("#ENC#");
            if (idxEnc < 0) {
                s.close();
                throw new IOException("WM_Central no entregó la clave simétrica cifrada en HELLO_OK");
            }
            String tramaClave = respuestaHello.substring(idxEnc + 1);
            String nuevaClaveSimetrica = WireProtocol.descifrar(tramaClave, claveCredencial);

            socketCentral = s;
            entradaCentral = in;
            salidaCentral = out;
            claveSimetrica = nuevaClaveSimetrica;
            centralConectada = true;
            requiereReautenticacion = false;
            ultimoEstadoCentral = "";
            motor.actualizarClaveSimetrica(nuevaClaveSimetrica);
            mensajeSeguridad = "Autenticada · Clave AES-256 activa (" + acortarToken(nuevaClaveSimetrica) + ")";
            System.out.println("[CENTRAL] Sesión autenticada y clave simétrica recibida para WS " + idWs + ".");
            return true;
        } catch (Exception e) {
            try { s.close(); } catch (IOException ignored) { }
            desconectarCentral("Imposible conectar con WM_Central: " + mensajeCorto(e));
            return false;
        }
    }

    private void enviarEstadoCentral() throws IOException {
        if (claveSimetrica == null || claveSimetrica.isEmpty()) {
            throw new IOException("No hay clave simétrica activa");
        }
        EstadoMotor estado = motor.estadoParaCentral();
        String idSolicitud = estado.idSolicitud == null ? "" : estado.idSolicitud;
        String tramaPlana = "STATUS#" + estado.estado + "#" + fmt(estado.caudal) + "#" + fmt(estado.volumen)
                + "#" + estado.segundos + "#" + idSolicitud + "#" + estado.operario;
        WireProtocol.enviarTramaCifrada(salidaCentral, tramaPlana, claveSimetrica);

        int ack = leerControl(entradaCentral, TIMEOUT_LECTURA_CENTRAL_MS);
        if (ack != WireProtocol.ACK) {
            throw new IOException("WM_Central no confirmó la trama de estado (código " + ack + ")");
        }
        String tramaRespuesta = WireProtocol.leerTrama(entradaCentral);
        WireProtocol.enviarControl(salidaCentral, WireProtocol.ACK);

        String respuesta;
        try {
            respuesta = WireProtocol.esTramaCifrada(tramaRespuesta)
                    ? WireProtocol.descifrar(tramaRespuesta, claveSimetrica)
                    : tramaRespuesta;
        } catch (IOException e) {
            mensajeSeguridad = "Mensajes con WM_Central no comprensibles (clave simétrica no válida): " + mensajeCorto(e);
            System.err.println("[SEGURIDAD] " + mensajeSeguridad);
            throw e;
        }

        if (respuesta != null && (respuesta.contains("KEY_REVOKED") || respuesta.contains("KEY_INVALID"))) {
            manejarClaveRevocadaPorCentral();
            return;
        }

        centralConectada = true;
        if (respuesta != null && respuesta.startsWith("ACK#STATUS#OK")) {
            if (!idSolicitud.isEmpty() && !"REGANDO".equals(estado.estado)) {
                ultimoAckCentral = idSolicitud;
            }
        }
        motor.confirmarConCentral(ultimoAckCentral, centralConectada);
        procesarComandosCentral(respuesta);
    }

    private void manejarClaveRevocadaPorCentral() {
        requiereReautenticacion = true;
        claveSimetrica = "";
        centralConectada = false;
        mensajeSeguridad = "CLAVE REVOCADA por WM_Central. Estación fuera de servicio; pulse 'Reautenticar en Central'.";
        System.err.println("[SEGURIDAD] " + mensajeSeguridad);
        motor.encolarComando("BLOCK_WS|KEY-REVOKED-" + UUID.randomUUID() + "|0|0");
        cerrarSocketCentral();
    }

    private void procesarComandosCentral(String respuesta) {
        if (respuesta == null) return;
        String[] partes = respuesta.split("#", -1);
        for (int i = 0; i < partes.length - 1; i++) {
            if ("CMD".equals(partes[i])) {
                String comando = partes[i + 1];
                if (!comando.trim().isEmpty()) {
                    motor.encolarComando(comando);
                    System.out.println("[CENTRAL] Orden cifrada recibida y descifrada: " + comando);
                }
            }
        }
    }

    private void desconectarCentral(String motivo) {
        if (centralConectada || socketCentral != null) {
            System.err.println(motor.estaDisponible()
                    ? "[CENTRAL] " + motivo + ". La WS continúa su riego en curso."
                    : "[CENTRAL] " + motivo);
        }
        centralConectada = false;
        motor.confirmarConCentral("", false);
        cerrarSocketCentral();
        if (!"SIN CONEXION".equals(ultimoEstadoCentral)) {
            ultimoEstadoCentral = "SIN CONEXION";
            ultimaLineaEstado = "";
        }
    }

    private void cerrarSocketCentral() {
        Socket s = socketCentral;
        socketCentral = null;
        entradaCentral = null;
        salidaCentral = null;
        centralConectada = false;
        if (s != null) try { s.close(); } catch (IOException ignored) { }
    }

    // ---------------------------------------------------------------- Consola

    private void iniciarConsola() {
        Thread consola = new Thread(() -> {
            Scanner in = new Scanner(System.in);
            while (ejecutando) {
                try {
                    System.out.println();
                    System.out.println("--- MENÚ WM_WS_M (monitor - Release 2) ---");
                    System.out.println("1. Iniciar riego local | 2. Bloquear WS | 3. Activar WS");
                    System.out.println("4. Parar riego         | 5. Ver estado");
                    System.out.println("6. Alta en WM_Registry (HTTPS) | 7. Reautenticar en WM_Central");
                    System.out.println("8. Baja en WM_Registry (HTTPS) | 0. Salir");
                    System.out.print("Opción: ");
                    if (!in.hasNextLine()) return;
                    String opcion = in.nextLine().trim();
                    switch (opcion) {
                        case "1": iniciarRiegoLocal(in); break;
                        case "2": enviarComandoLocal("BLOCK_WS"); break;
                        case "3": enviarComandoLocal("ACTIVATE_WS"); break;
                        case "4": enviarComandoLocal("STOP_IRRIGATION"); break;
                        case "5": imprimirEstadoForzado(); break;
                        case "6":
                            String errAlta = registrarEnRegistry();
                            System.out.println(errAlta == null
                                    ? "Alta en WM_Registry completada; conectando con WM_Central..."
                                    : "Fallo en alta: " + errAlta);
                            break;
                        case "7":
                            String errReauth = reautenticarConCentral();
                            System.out.println(errReauth == null
                                    ? "Reautenticación solicitada."
                                    : errReauth);
                            break;
                        case "8":
                            String errBaja = darDeBajaEnRegistry();
                            System.out.println(errBaja == null
                                    ? "WS dada de baja correctamente en WM_Registry."
                                    : "Fallo en baja: " + errBaja);
                            break;
                        case "0":
                            System.out.println("Cerrando monitor...");
                            ejecutando = false;
                            return;
                        default: System.out.println("Opción no válida.");
                    }
                } catch (Exception e) {
                    System.err.println("Consola del monitor: " + mensajeCorto(e));
                }
            }
        }, "wm-ws-monitor-console");
        consola.setDaemon(true);
        consola.start();
    }

    private void iniciarRiegoLocal(Scanner in) {
        System.out.print("Duración del riego en segundos (1-86400): ");
        if (!in.hasNextLine()) return;
        int duracion;
        try {
            duracion = Integer.parseInt(in.nextLine().trim());
        } catch (NumberFormatException e) {
            System.out.println("Duración no válida.");
            return;
        }
        String err = solicitarRiegoLocal(duracion);
        System.out.println(err == null ? "Solicitud de riego local enviada al motor." : err);
    }

    private void enviarComandoLocal(String tipo) {
        String error = enviarComandoMonitor(tipo);
        System.out.println(error == null ? "Orden " + tipo + " enviada al motor." : error);
    }

    public String solicitarRiegoLocal(int duracion) {
        if (requiereReautenticacion) {
            return "No se puede iniciar un riego: clave simétrica revocada por WM_Central. Reautentique la WS.";
        }
        if (!centralConectada) {
            return "No se puede iniciar un riego: Imposible conectar con WM_Central.";
        }
        if (!motor.estaDisponible()) {
            return "No se puede iniciar un riego: la estación no está disponible (averiada o bloqueada).";
        }
        if (duracion < 1 || duracion > 86400) {
            return "La duración debe estar entre 1 y 86400 segundos.";
        }
        motor.encolarComando("START_IRRIGATION|LOCAL-" + UUID.randomUUID() + "|0|" + duracion);
        return null;
    }

    public String enviarComandoMonitor(String tipo) {
        if (!motor.estaConectado()) {
            return "No se puede enviar la orden: el motor no está conectado.";
        }
        if ("ACTIVATE_WS".equals(tipo) && requiereReautenticacion) {
            return "La clave simétrica fue revocada por WM_Central. Pulse 'Reautenticar en Central' primero.";
        }
        motor.encolarComando(tipo + "|LOCAL-" + UUID.randomUUID() + "|0|0");
        return null;
    }

    public VistaMonitor vistaMonitor() {
        EstadoMotor estado = motor.estadoParaCentral();
        return new VistaMonitor(idWs, ubicacion, caudalNominal, centralConectada,
                motor.estaConectado(), motor.sinRespuesta(), estado.estado,
                estado.caudal, estado.volumen, estado.segundos,
                estado.idSolicitud, estado.operario, ultimoAckCentral,
                urlRegistry, tieneCredencial(),
                claveSimetrica != null && !claveSimetrica.isEmpty(),
                requiereReautenticacion, mensajeSeguridad);
    }

    // ---------------------------------------------------------------- Panel

    private void imprimirEstado() {
        EstadoMotor e = motor.estadoParaCentral();
        String motorTxt = motor.estaConectado()
                ? (motor.sinRespuesta() ? "SIN RESPUESTA" : "OK")
                : "DESCONECTADO";
        String segTxt = requiereReautenticacion ? "CLAVE_REVOCADA"
                : (claveSimetrica != null && !claveSimetrica.isEmpty() ? "AES-256" : "SIN_CLAVE");
        String linea = String.format(Locale.ROOT,
                "WS %d [%s] | CENTRAL: %s (%s) | MOTOR: %s | ESTADO: %s | Caudal: %s L/min | Agua: %s L%s",
                idWs, ubicacion, centralConectada ? "CONECTADA" : "SIN CONEXIÓN", segTxt, motorTxt,
                etiquetaEstado(e.estado), fmt(e.caudal), fmt(e.volumen),
                e.operario > 0 ? " | Operario: " + e.operario : "");
        if (!linea.equals(ultimaLineaEstado)) {
            ultimaLineaEstado = linea;
            System.out.println("[" + hora() + "] " + linea);
        }
    }

    private void imprimirEstadoForzado() {
        ultimaLineaEstado = "";
        imprimirEstado();
    }

    private static String etiquetaEstado(String estado) {
        if (estado == null) return "?";
        switch (estado) {
            case "ACTIVADA": return "Available (VERDE)";
            case "REGANDO": return "Watering (VERDE)";
            case "FUGA": return "Leak / Avería (ROJO)";
            case "FUERA_SERVICIO": return "Out of Service (NARANJA)";
            case "DESCONECTADA": return "Disconnected (GRIS)";
            default: return estado;
        }
    }

    void detener() {
        ejecutando = false;
        motor.detener();
        cerrarSocketCentral();
    }

    // ---------------------------------------------------------------- Cliente HTTPS Registry

    private static final class RespuestaHttp {
        final int codigo;
        final String cuerpo;
        RespuestaHttp(int codigo, String cuerpo) {
            this.codigo = codigo;
            this.cuerpo = cuerpo == null ? "" : cuerpo;
        }
    }

    private static RespuestaHttp peticionHttps(String metodo, String url, String cuerpoJson) throws Exception {
        HttpsURLConnection conn = (HttpsURLConnection) URI.create(url).toURL().openConnection();
        if (url.startsWith("https://")) {
            SSLContext sc = crearSslContextConfianzaLaboratorio();
            conn.setSSLSocketFactory(sc.getSocketFactory());
            conn.setHostnameVerifier((hostname, session) -> true);
        }
        conn.setRequestMethod(metodo);
        conn.setConnectTimeout(6_000);
        conn.setReadTimeout(8_000);
        conn.setRequestProperty("Accept", "application/json");
        if (cuerpoJson != null) {
            byte[] bytes = cuerpoJson.getBytes(StandardCharsets.UTF_8);
            conn.setDoOutput(true);
            conn.setRequestProperty("Content-Type", "application/json; charset=utf-8");
            try (OutputStream out = conn.getOutputStream()) {
                out.write(bytes);
            }
        }
        int code = conn.getResponseCode();
        InputStream stream = code >= 200 && code < 400 ? conn.getInputStream() : conn.getErrorStream();
        String resp = "";
        if (stream != null) {
            try (InputStream in = stream) {
                resp = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
        }
        return new RespuestaHttp(code, resp);
    }

    private static SSLContext crearSslContextConfianzaLaboratorio() throws Exception {
        TrustManager[] trustAll = new TrustManager[]{
                new X509TrustManager() {
                    @Override public void checkClientTrusted(X509Certificate[] chain, String authType) { }
                    @Override public void checkServerTrusted(X509Certificate[] chain, String authType) { }
                    @Override public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
                }
        };
        SSLContext sc = SSLContext.getInstance("TLS");
        sc.init(null, trustAll, new SecureRandom());
        return sc;
    }

    private static String extraerCampoJson(String json, String campo) {
        if (json == null || campo == null) return null;
        Pattern p = Pattern.compile("\"" + Pattern.quote(campo) + "\"\\s*:\\s*\"([^\"]*)\"");
        Matcher m = p.matcher(json);
        return m.find() ? m.group(1) : null;
    }

    private static String escaparJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String acortarToken(String t) {
        if (t == null || t.length() <= 10) return t == null ? "-" : t;
        return t.substring(0, 6) + "..." + t.substring(t.length() - 4);
    }

    // ---------------------------------------------------------------- Utilidades

    private static int leerControl(InputStream in, int timeoutMs) throws IOException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            int b = in.read();
            if (b < 0) throw new IOException("La conexión se ha cerrado");
            if (b == WireProtocol.ACK || b == WireProtocol.NACK || b == WireProtocol.ENQ || b == WireProtocol.EOT) {
                return b;
            }
        }
        throw new SocketTimeoutException("Tiempo de espera agotado leyendo un byte de control");
    }

    private static String mensajeCorto(Throwable t) {
        String m = t.getMessage();
        if (m == null || m.trim().isEmpty()) m = t.getClass().getSimpleName();
        return m;
    }

    private static String fmt(double v) { return String.format(Locale.ROOT, "%.2f", v); }

    private static String hora() {
        return java.time.LocalTime.now().withNano(0).toString();
    }

    private static void dormir(long ms) {
        if (ms <= 0) return;
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    // ---------------------------------------------------------------- Motor

    public static final class VistaMonitor {
        public final int idWs;
        public final String ubicacion;
        public final double caudalNominal;
        public final boolean centralConectada;
        public final boolean motorConectado;
        public final boolean motorSinRespuesta;
        public final String estadoMotor;
        public final double caudalLMin;
        public final double litros;
        public final long segundos;
        public final String idSolicitud;
        public final int idOperario;
        public final String ultimoAckCentral;
        public final String urlRegistry;
        public final boolean tieneCredencial;
        public final boolean cifradoActivo;
        public final boolean claveRevocada;
        public final String mensajeSeguridad;

        VistaMonitor(int idWs, String ubicacion, double caudalNominal, boolean centralConectada,
                     boolean motorConectado, boolean motorSinRespuesta, String estadoMotor,
                     double caudalLMin, double litros, long segundos,
                     String idSolicitud, int idOperario, String ultimoAckCentral,
                     String urlRegistry, boolean tieneCredencial, boolean cifradoActivo,
                     boolean claveRevocada, String mensajeSeguridad) {
            this.idWs = idWs;
            this.ubicacion = ubicacion;
            this.caudalNominal = caudalNominal;
            this.centralConectada = centralConectada;
            this.motorConectado = motorConectado;
            this.motorSinRespuesta = motorSinRespuesta;
            this.estadoMotor = estadoMotor;
            this.caudalLMin = caudalLMin;
            this.litros = litros;
            this.segundos = segundos;
            this.idSolicitud = idSolicitud;
            this.idOperario = idOperario;
            this.ultimoAckCentral = ultimoAckCentral;
            this.urlRegistry = urlRegistry;
            this.tieneCredencial = tieneCredencial;
            this.cifradoActivo = cifradoActivo;
            this.claveRevocada = claveRevocada;
            this.mensajeSeguridad = mensajeSeguridad;
        }
    }

    static final class EstadoMotor {
        String estado = "FUGA";
        double caudal;
        double volumen;
        long segundos;
        String idSolicitud = "";
        int operario;
    }

    /**
     * Enlace con WM_WS_E. Le entrega la identidad y la clave simétrica recibida de
     * WM_Central; cuando hay clave simétrica activa, cifra con AES-256-GCM todas las
     * tramas CMD y POLL/STATUS hacia y desde el motor.
     */
    static final class EnlaceMotor extends Thread {
        private final WM_WS_M monitor;
        private final int puerto;
        private final BlockingQueue<String> comandos = new LinkedBlockingQueue<>();

        private volatile boolean activo = true;
        private volatile boolean conectado;
        private volatile boolean sinRespuesta;
        private volatile long ultimoMensaje;
        private volatile String ultimoAckCentral = "";
        private volatile boolean centralConectada;
        private volatile String claveSimetricaMotor = "";
        private volatile boolean clavePendienteEnviar;

        private volatile String estado = "FUGA";
        private volatile double caudal;
        private volatile double volumen;
        private volatile long segundos;
        private volatile String idSolicitud = "";
        private volatile int operario;

        private volatile Socket socketActual;
        private ServerSocket servidor;

        EnlaceMotor(WM_WS_M monitor, int puerto) {
            super("wm-ws-engine-link");
            this.monitor = monitor;
            this.puerto = puerto;
            setDaemon(true);
        }

        void encolarComando(String comando) {
            if (comando != null && !comando.trim().isEmpty()) comandos.offer(comando);
        }

        void actualizarClaveSimetrica(String nuevaClave) {
            this.claveSimetricaMotor = nuevaClave == null ? "" : nuevaClave.trim();
            this.clavePendienteEnviar = true;
        }

        void confirmarConCentral(String idSolicitud, boolean online) {
            this.ultimoAckCentral = idSolicitud == null ? "" : idSolicitud;
            this.centralConectada = online;
        }

        boolean estaConectado() { return conectado; }
        boolean sinRespuesta() { return sinRespuesta || (conectado && System.currentTimeMillis() - ultimoMensaje > MOTOR_OBSOLETO_MS); }
        boolean estaDisponible() { return conectado && !sinRespuesta() && "ACTIVADA".equals(estado); }

        EstadoMotor estadoParaCentral() {
            EstadoMotor e = new EstadoMotor();
            boolean motorCaido = !conectado || sinRespuesta() || "FUGA".equals(estado) ||
                    System.currentTimeMillis() - ultimoMensaje > MOTOR_OBSOLETO_MS;
            if (motorCaido) {
                e.estado = "FUGA";
                e.caudal = 0;
                e.volumen = volumen;
                e.segundos = segundos;
                e.idSolicitud = idSolicitud;
                e.operario = operario;
            } else {
                e.estado = estado;
                e.caudal = caudal;
                e.volumen = volumen;
                e.segundos = segundos;
                e.idSolicitud = idSolicitud;
                e.operario = operario;
            }
            return e;
        }

        @Override
        public void run() {
            try {
                servidor = new ServerSocket();
                servidor.setReuseAddress(true);
                servidor.bind(new InetSocketAddress(puerto));
            } catch (IOException e) {
                System.err.println("[MOTOR] No se pudo abrir el puerto " + puerto + ": " + e.getMessage());
                activo = false;
                return;
            }
            System.out.println("[MOTOR] Esperando conexión de WM_WS_E en el puerto " + puerto + "...");

            while (activo) {
                try {
                    Socket s = servidor.accept();
                    atenderMotor(s);
                } catch (IOException e) {
                    if (activo) {
                        System.err.println("[MOTOR] Error de enlace: " + mensajeCorto(e) + ". Se reintenta...");
                        dormir(700);
                    }
                }
            }
            cerrarServidor();
        }

        private void atenderMotor(Socket s) {
            socketActual = s;
            String claveActivaEnMotor = "";
            try {
                s.setKeepAlive(true);
                s.setSoTimeout((int) Math.max(MOTOR_OBSOLETO_MS, SONDEO_MOTOR_MS + 1_500));
                InputStream in = new BufferedInputStream(s.getInputStream());
                OutputStream out = new BufferedOutputStream(s.getOutputStream());

                String ubicacion = URLEncoder.encode(monitor.ubicacion, StandardCharsets.UTF_8.name());
                String claveInicial = claveSimetricaMotor;
                WireProtocol.enviarTrama(out, "ID#" + monitor.idWs + "#" + ubicacion + "#" + fmt(monitor.caudalNominal)
                        + "#" + (claveInicial == null ? "" : claveInicial));
                int ack = in.read();
                if (ack != WireProtocol.ACK) throw new IOException("El motor no confirmó la identificación (código " + ack + ")");
                claveActivaEnMotor = claveInicial == null ? "" : claveInicial;
                clavePendienteEnviar = false;
                System.out.println("[MOTOR] WM_WS_E identificado correctamente"
                        + (!claveActivaEnMotor.isEmpty() ? " (canal motor cifrado AES-256-GCM)." : "."));

                conectado = true;
                sinRespuesta = false;
                ultimoMensaje = System.currentTimeMillis();

                while (activo && !s.isClosed()) {
                    // Si la central entregó o rotó la clave simétrica, se actualiza en el motor.
                    if (clavePendienteEnviar) {
                        String nueva = claveSimetricaMotor;
                        String tramaKey = "KEY#" + (nueva == null ? "" : nueva);
                        if (!claveActivaEnMotor.isEmpty()) {
                            tramaKey = WireProtocol.cifrar(tramaKey, claveActivaEnMotor);
                        }
                        WireProtocol.enviarTrama(out, tramaKey);
                        int ck = in.read();
                        if (ck != WireProtocol.ACK) {
                            throw new IOException("El motor no confirmó la actualización de clave simétrica");
                        }
                        claveActivaEnMotor = nueva == null ? "" : nueva;
                        clavePendienteEnviar = false;
                    }

                    String comando = comandos.poll(SONDEO_MOTOR_MS, TimeUnit.MILLISECONDS);
                    if (comando != null) {
                        String tramaCmd = "CMD#" + comando;
                        if (!claveActivaEnMotor.isEmpty()) {
                            tramaCmd = WireProtocol.cifrar(tramaCmd, claveActivaEnMotor);
                        }
                        WireProtocol.enviarTrama(out, tramaCmd);
                        int c = in.read();
                        if (c == WireProtocol.NACK) {
                            comandos.offer(comando);
                        } else if (c != WireProtocol.ACK) {
                            throw new IOException("El motor no confirmó la orden (código " + c + ")");
                        }
                    }

                    String tramaPoll = "POLL#" + (centralConectada ? "1" : "0") + "#" + nz(ultimoAckCentral);
                    if (!claveActivaEnMotor.isEmpty()) {
                        tramaPoll = WireProtocol.cifrar(tramaPoll, claveActivaEnMotor);
                    }
                    WireProtocol.enviarTrama(out, tramaPoll);

                    try {
                        String respuestaBruta = WireProtocol.leerTrama(in);
                        String respuesta = WireProtocol.esTramaCifrada(respuestaBruta) && !claveActivaEnMotor.isEmpty()
                                ? WireProtocol.descifrar(respuestaBruta, claveActivaEnMotor)
                                : respuestaBruta;
                        if ("KO".equals(respuesta)) {
                            marcarCaida();
                        } else {
                            procesarEstado(respuesta);
                        }
                    } catch (SocketTimeoutException timeout) {
                        marcarCaida();
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                if (activo) System.err.println("[MOTOR] Enlace perdido: " + mensajeCorto(e));
            } finally {
                conectado = false;
                sinRespuesta = true;
                socketActual = null;
                try { s.close(); } catch (IOException ignored) { }
            }
        }

        private void procesarEstado(String respuesta) {
            if (respuesta == null || !respuesta.startsWith("STATUS#")) return;
            String[] p = respuesta.split("#", -1);
            if (p.length < 7) return;
            String nuevoEstado = p[1].trim().toUpperCase(Locale.ROOT);
            if (!"ACTIVADA".equals(nuevoEstado) && !"REGANDO".equals(nuevoEstado) &&
                    !"FUERA_SERVICIO".equals(nuevoEstado) && !"FUGA".equals(nuevoEstado)) {
                return;
            }
            estado = nuevoEstado;
            caudal = numero(p[2], caudal);
            volumen = numero(p[3], volumen);
            segundos = (long) numero(p[4], segundos);
            idSolicitud = p[5] == null ? "" : p[5];
            operario = (int) numero(p[6], operario);
            sinRespuesta = false;
            ultimoMensaje = System.currentTimeMillis();
        }

        private void marcarCaida() {
            sinRespuesta = true;
            estado = "FUGA";
            caudal = 0;
        }

        void detener() {
            activo = false;
            Socket s = socketActual;
            if (s != null) try { s.close(); } catch (IOException ignored) { }
            cerrarServidor();
            interrupt();
        }

        private void cerrarServidor() {
            ServerSocket ss = servidor;
            servidor = null;
            if (ss != null) try { ss.close(); } catch (IOException ignored) { }
        }

        private static String nz(String s) { return s == null ? "" : s; }

        private static double numero(String s, double fallback) {
            try {
                double v = Double.parseDouble(s.trim());
                return Double.isFinite(v) && v >= 0 ? v : fallback;
            } catch (Exception e) {
                return fallback;
            }
        }
    }

    // ---------------------------------------------------------------- Parámetros

    private static final class Parametros {
        int puertoMotor;
        String ipCentral;
        int puertoCentral;
        int idWs;
        String ubicacion;
        double caudal;
        long intervaloMs = 1_000L;
        String urlRegistry;
        String dirEstado;

        static Parametros cargar(String[] args) {
            Parametros p = new Parametros();
            p.urlRegistry = env("WM_REGISTRY_URL", "https://localhost:8443").trim();
            p.dirEstado = env("WM_WS_STATE_DIR", "data").trim();
            if (args.length >= 6) {
                p.puertoMotor = entero(args[0], "puerto del motor");
                p.ipCentral = args[1].trim();
                p.puertoCentral = entero(args[2], "puerto de WM_Central");
                p.idWs = entero(args[3], "ID de la WS");
                p.ubicacion = args[4].trim();
                p.caudal = decimal(args[5], "caudal");
                if (args.length >= 7) p.intervaloMs = entero(args[6], "intervalo de estado");
                if (args.length >= 8) p.urlRegistry = args[7].trim();
            } else {
                p.puertoMotor = entero(env("WM_MONITOR_PORT", "6000"), "WM_MONITOR_PORT");
                p.ipCentral = env("WM_CENTRAL_HOST", "localhost").trim();
                p.puertoCentral = entero(env("WM_CENTRAL_PORT", "5000"), "WM_CENTRAL_PORT");
                p.idWs = entero(env("WM_WS_ID", "1"), "WM_WS_ID");
                p.ubicacion = env("WM_WS_LOCATION", "Alicante, ES").trim();
                p.caudal = decimal(env("WM_WS_FLOW", "10.0"), "WM_WS_FLOW");
                p.intervaloMs = entero(env("WM_STATUS_INTERVAL_MS", "1000"), "WM_STATUS_INTERVAL_MS");
            }
            if (p.puertoMotor < 1 || p.puertoMotor > 65535 || p.puertoCentral < 1 || p.puertoCentral > 65535) {
                throw new IllegalArgumentException("Los puertos deben estar entre 1 y 65535.");
            }
            if (p.ipCentral.isEmpty()) throw new IllegalArgumentException("La IP de WM_Central no puede estar vacía.");
            if (p.idWs <= 0) throw new IllegalArgumentException("El ID de la WS debe ser positivo.");
            if (p.ubicacion.isEmpty()) throw new IllegalArgumentException("La ubicación no puede estar vacía.");
            if (!Double.isFinite(p.caudal) || p.caudal <= 0) throw new IllegalArgumentException("El caudal debe ser mayor que cero.");
            if (p.intervaloMs < 250) throw new IllegalArgumentException("El intervalo de estado debe ser >= 250 ms.");
            return p;
        }

        static String env(String nombre, String porDefecto) {
            String v = System.getenv(nombre);
            return v == null || v.trim().isEmpty() ? porDefecto : v;
        }

        private static int entero(String valor, String nombre) {
            try { return Integer.parseInt(valor.trim()); }
            catch (Exception e) { throw new IllegalArgumentException(nombre + " debe ser un entero."); }
        }

        private static double decimal(String valor, String nombre) {
            try {
                double v = Double.parseDouble(valor.trim().replace(',', '.'));
                if (!Double.isFinite(v)) throw new NumberFormatException();
                return v;
            } catch (Exception e) {
                throw new IllegalArgumentException(nombre + " debe ser un número.");
            }
        }
    }
}
