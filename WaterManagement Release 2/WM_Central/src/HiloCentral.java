import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Atiende una conexión persistente de monitor WS. Un hilo por estación conectada.
 *
 * Release 2:
 *  - Verifica durante el saludo HELLO que la WS esté dada de alta en WM_Registry y que
 *    su credencial sea válida (el payload de identificación viaja cifrado con la clave
 *    derivada del hash SHA-256 de la credencial, sin exponer datos en claro).
 *  - Si la autenticación tiene éxito, WM_Central genera una clave simétrica AES-256
 *    ÚNICA para esa WS, la devuelve cifrada en HELLO_OK y a partir de ese instante
 *    todas las tramas STATUS y ACK#STATUS#OK#CMD#... se cifran con AES-256-GCM.
 *  - Si WM_Central revoca/restaura la clave de la WS, responde KEY_REVOKED y cierra
 *    la sesión hasta que el monitor realice una nueva autenticación.
 */
public final class HiloCentral extends Thread {
    private final Socket socket;
    private final CentralService central;
    private volatile int idWs = -1;
    private volatile boolean registrada;
    private volatile boolean cerrada;
    private volatile String claveSimetrica;
    private InputStream entrada;
    private OutputStream salida;

    public HiloCentral(Socket socket, CentralService central) {
        super("wm-central-ws-socket-" + socket.getRemoteSocketAddress());
        this.socket = socket;
        this.central = central;
        setDaemon(true);
    }

    @Override
    public void run() {
        try {
            socket.setKeepAlive(true);
            socket.setSoTimeout(6_000); // el monitor envía estado cada segundo
            entrada = new BufferedInputStream(socket.getInputStream());
            salida = new BufferedOutputStream(socket.getOutputStream());

            int enq = entrada.read();
            if (enq != WireProtocol.ENQ) {
                WireProtocol.enviarControl(salida, WireProtocol.NACK);
                throw new IOException("Se esperaba ENQ al establecer la sesión");
            }
            WireProtocol.enviarControl(salida, WireProtocol.ACK);

            String saludo = recibirTramaCliente();
            if (saludo == null) throw new EOFException("La WS cerró el socket durante el saludo");
            String respuestaSaludo = procesarSaludo(saludo);
            enviarRespuestaYEsperarAck(respuestaSaludo);
            if (!registrada) throw new IOException("La WS no pudo registrarse/autenticarse: " + respuestaSaludo);

            System.out.println("WS " + idWs + " autenticada con cifrado simétrico AES-256-GCM; sesión establecida.");
            while (!cerrada && !socket.isClosed()) {
                String tramaCliente = recibirTramaCliente();
                if (tramaCliente == null) break; // EOT del monitor

                // Si la clave ha sido revocada desde WM_Central ("Restaurar claves"),
                // se notifica al monitor y se cierra la sesión.
                if (central.estaClaveRevocada(idWs) || claveSimetrica == null) {
                    String aviso = "ACK#STATUS#KO#KEY_REVOKED";
                    try {
                        enviarRespuestaYEsperarAck(claveSimetrica != null
                                ? WireProtocol.cifrar(aviso, claveSimetrica) : aviso);
                    } catch (Exception ignorada) { }
                    cerrarDesdeReemplazo();
                    break;
                }

                String mensaje;
                if (WireProtocol.esTramaCifrada(tramaCliente)) {
                    try {
                        mensaje = WireProtocol.descifrar(tramaCliente, claveSimetrica);
                    } catch (IOException e) {
                        central.auditar("WS " + idWs, direccionRemota(), "ERROR_CIFRADO_WS",
                                "No se pudo descifrar trama de WS " + idWs + ": " + e.getMessage());
                        enviarRespuestaYEsperarAck("ACK#STATUS#KO#KEY_INVALID");
                        break;
                    }
                } else {
                    central.auditar("WS " + idWs, direccionRemota(), "TRAMA_SIN_CIFRAR_RECHAZADA",
                            "Se rechazó una trama en claro de WS " + idWs + " (se exige cifrado simétrico).");
                    enviarRespuestaYEsperarAck(WireProtocol.cifrar("ACK#STATUS#KO#ENCRYPTION_REQUIRED", claveSimetrica));
                    continue;
                }

                String respuesta = procesarMensaje(mensaje);
                if (central.estaClaveRevocada(idWs)) {
                    String aviso = WireProtocol.cifrar("ACK#STATUS#KO#KEY_REVOKED", claveSimetrica);
                    enviarRespuestaYEsperarAck(aviso);
                    cerrarDesdeReemplazo();
                    break;
                }

                List<String> comandos = central.tomarComandos(idWs);
                String respuestaFinal = adjuntarComandos(respuesta, comandos);
                String respuestaCifrada = WireProtocol.cifrar(respuestaFinal, claveSimetrica);
                try {
                    enviarRespuestaYEsperarAck(respuestaCifrada);
                } catch (IOException e) {
                    central.reencolarComandos(idWs, comandos);
                    throw e;
                }
            }
        } catch (SocketTimeoutException e) {
            if (!cerrada) System.err.println("Timeout de comunicación con WS " + idWs + "; se marca desconectada.");
        } catch (IOException e) {
            if (!cerrada) System.err.println("Conexión de WS " + idWs + " finalizada: " + e.getMessage());
        } catch (RuntimeException e) {
            if (!cerrada) System.err.println("Error atendiendo WS " + idWs + ": " + e.getMessage());
        } finally {
            if (registrada) central.desregistrarEstacion(idWs, this);
            cerrarSocket();
        }
    }

    /** Lee una petición, notifica ACK/NACK de su trama y devuelve DATA. */
    private String recibirTramaCliente() throws IOException {
        while (!cerrada && !socket.isClosed()) {
            int primero = entrada.read();
            if (primero < 0) throw new EOFException("La WS cerró el socket");
            if (primero == WireProtocol.EOT) return null;
            if (primero != WireProtocol.STX) {
                WireProtocol.enviarControl(salida, WireProtocol.NACK);
                System.err.println("WS " + idWs + ": se esperaba STX/EOT; recibido " + primero);
                continue;
            }
            try {
                String datos = WireProtocol.leerTramaTrasStx(entrada);
                WireProtocol.enviarControl(salida, WireProtocol.ACK);
                return datos;
            } catch (WireProtocol.BadLrcException e) {
                WireProtocol.enviarControl(salida, WireProtocol.NACK);
                System.err.println("WS " + idWs + ": " + e.getMessage() + "; esperando retransmisión.");
            }
        }
        return null;
    }

    private void enviarRespuestaYEsperarAck(String respuesta) throws IOException {
        for (int intento = 1; intento <= 3; intento++) {
            WireProtocol.enviarTrama(salida, respuesta);
            int confirmacion = entrada.read();
            if (confirmacion == WireProtocol.ACK) return;
            if (confirmacion == WireProtocol.NACK) {
                System.err.println("WS " + idWs + ": no validó la respuesta de CENTRAL; reintentando (" + intento + "/3).");
                continue;
            }
            if (confirmacion < 0) throw new EOFException("La WS cerró antes de confirmar la respuesta");
            if (confirmacion == WireProtocol.EOT) throw new EOFException("La WS terminó la sesión antes de confirmar la respuesta");
            throw new IOException("Se esperaba ACK/NACK de la respuesta y llegó " + confirmacion);
        }
        throw new IOException("La WS rechazó tres veces una respuesta de CENTRAL");
    }

    private static String adjuntarComandos(String respuesta, List<String> comandos) {
        if (comandos == null || comandos.isEmpty()) return respuesta;
        StringBuilder sb = new StringBuilder(respuesta == null ? "" : respuesta);
        for (String comando : comandos) sb.append("#CMD#").append(comando);
        return sb.toString();
    }

    /**
     * Formatos admitidos para HELLO en Release 2:
     *  1) Cifrado extremo a extremo con la credencial del Registry (recomendado):
     *     HELLO#<idWs>#ENC#<iv>#<ciphertext>
     *     donde el texto plano descifrado con claveDesdeHexSha256(credencial_hash) es:
     *     AUTH#<idWs>#<ubicacion_codificada>#<caudal>
     *  2) Con credencial explícita:
     *     HELLO#<idWs>#<ubicacion_codificada>#<caudal>#<credencial>
     */
    private String procesarSaludo(String mensaje) {
        String[] h = mensaje.split("#", -1);
        if (h.length < 3 || !"HELLO".equals(h[0])) {
            central.auditar("WS ?", direccionRemota(), "AUTENTICACION_FALLIDA",
                    "Saludo HELLO mal formado desde " + direccionRemota());
            return "HELLO_OK#KO#Formato HELLO inválido";
        }
        idWs = entero(h[1], -1);
        if (idWs <= 0) {
            central.auditar("WS ?", direccionRemota(), "AUTENTICACION_FALLIDA",
                    "ID de WS inválido en HELLO desde " + direccionRemota());
            return "HELLO_OK#KO#ID de WS inválido";
        }

        if (!central.puedeRegistrar(idWs)) {
            central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                    "WS " + idWs + " no permitida por lista blanca WM_WS_ALLOWED_IDS.");
            return "HELLO_OK#KO#WS no autorizada en CENTRAL";
        }

        String credencialHash = central.obtenerCredencialHashRegistry(idWs);
        if (credencialHash == null) {
            central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                    "Denegada: la WS " + idWs + " no se ha dado de alta previamente en WM_Registry.");
            return "HELLO_OK#KO#WS_NO_REGISTRADA_EN_REGISTRY";
        }

        if (central.credencialCaducadaRegistry(idWs)) {
            central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                    "Denegada: la credencial de WM_Registry de la WS " + idWs + " ha caducado.");
            return "HELLO_OK#KO#TOKEN_CADUCADO";
        }

        String claveCredencial;
        try {
            claveCredencial = WireProtocol.claveDesdeHexSha256(credencialHash);
        } catch (IOException e) {
            central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                    "Hash de credencial corrupto en BD para WS " + idWs);
            return "HELLO_OK#KO#ERROR_CREDENCIAL_BD";
        }

        String ubicacion;
        double caudalNominal;

        if (h.length == 5 && "ENC".equals(h[2])) {
            String tramaCifrada = "ENC#" + h[3] + "#" + h[4];
            String plano;
            try {
                plano = WireProtocol.descifrar(tramaCifrada, claveCredencial);
            } catch (IOException e) {
                central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                        "Credencial inválida al descifrar saludo HELLO de WS " + idWs);
                return "HELLO_OK#KO#CREDENCIAL_INVALIDA";
            }
            String[] p = plano.split("#", -1);
            if (p.length < 4 || !"AUTH".equals(p[0]) || entero(p[1], -1) != idWs) {
                central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                        "Payload AUTH interno no coincide con WS " + idWs);
                return "HELLO_OK#KO#PAYLOAD_AUTH_INVALIDO";
            }
            try { ubicacion = URLDecoder.decode(p[2], StandardCharsets.UTF_8.name()); }
            catch (Exception e) { ubicacion = p[2]; }
            caudalNominal = decimal(p[3], -1);
        } else if (h.length >= 5) {
            try { ubicacion = URLDecoder.decode(h[2], StandardCharsets.UTF_8.name()); }
            catch (Exception e) { ubicacion = h[2]; }
            caudalNominal = decimal(h[3], -1);
            String credencialRecibida = h[4].trim();
            if (credencialRecibida.isEmpty()) {
                central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                        "La WS " + idWs + " no envió credencial de WM_Registry.");
                return "HELLO_OK#KO#FALTA_CREDENCIAL_REGISTRY";
            }
            try {
                String hashRecibido = credencialRecibida.length() == 64 && credencialRecibida.matches("[0-9a-fA-F]+")
                        ? credencialRecibida.toLowerCase()
                        : WireProtocol.sha256Hex(credencialRecibida);
                if (!credencialHash.equalsIgnoreCase(hashRecibido)) {
                    central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                            "Credencial de WM_Registry incorrecta para WS " + idWs);
                    return "HELLO_OK#KO#CREDENCIAL_INVALIDA";
                }
            } catch (IOException e) {
                return "HELLO_OK#KO#ERROR_VALIDANDO_CREDENCIAL";
            }
        } else {
            central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                    "Saludo HELLO sin credenciales de WM_Registry para WS " + idWs);
            return "HELLO_OK#KO#WS_NO_AUTENTICADA_REQUIERE_REGISTRY";
        }

        if (ubicacion == null || ubicacion.trim().isEmpty() || caudalNominal <= 0) {
            central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                    "Ubicación o caudal inválidos en HELLO de WS " + idWs);
            return "HELLO_OK#KO#Ubicación o caudal inválidos";
        }

        String nuevaClaveSimetrica = central.autenticarEstacion(idWs, ubicacion.trim(), caudalNominal, this);
        if (nuevaClaveSimetrica == null) {
            central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_FALLIDA",
                    "No se pudo registrar la sesión de WS " + idWs + " en SQLite.");
            return "HELLO_OK#KO#No se pudo registrar la estación en SQLite";
        }

        String claveCifrada;
        try {
            claveCifrada = WireProtocol.cifrar(nuevaClaveSimetrica, claveCredencial);
        } catch (IOException e) {
            return "HELLO_OK#KO#Error cifrando clave simétrica";
        }

        this.claveSimetrica = nuevaClaveSimetrica;
        this.registrada = true;
        central.auditar("WS " + idWs, direccionRemota(), "AUTENTICACION_EXITOSA",
                "WS " + idWs + " (" + ubicacion.trim() + ") autenticada; clave simétrica única AES-256 entregada.");
        return "HELLO_OK#OK#WS_" + idWs + "_REGISTRADA#" + claveCifrada;
    }

    private String procesarMensaje(String mensaje) {
        String[] p = mensaje.split("#", -1);
        if (p.length == 7 && "STATUS".equals(p[0])) {
            String estado = p[1];
            double caudal = decimal(p[2], -1);
            double volumen = decimal(p[3], -1);
            long transcurrido = enteroLargo(p[4], -1);
            String idSolicitud = p[5];
            int idOperario = entero(p[6], 0);
            if (caudal < 0 || volumen < 0 || transcurrido < 0) return "ACK#STATUS#KO#TELEMETRIA_INVALIDA";
            boolean aceptado = central.alRecibirEstado(idWs, estado, caudal, volumen, transcurrido, idSolicitud, idOperario, this);
            return aceptado ? "ACK#STATUS#OK" : "ACK#STATUS#KO#ESTADO_INVALIDO_O_SESION_ANTIGUA";
        }
        if (p.length == 1 && "PING".equals(p[0])) return "PONG";
        return "ACK#KO#OPERACION_DESCONOCIDA";
    }

    public boolean sesionAbierta() { return !cerrada && socket.isConnected() && !socket.isClosed(); }

    public String direccionRemota() {
        if (socket.getInetAddress() != null) {
            return socket.getInetAddress().getHostAddress() + ":" + socket.getPort();
        }
        SocketAddress direccion = socket.getRemoteSocketAddress();
        return String.valueOf(direccion);
    }

    public void cerrarDesdeReemplazo() {
        cerrada = true;
        cerrarSocket();
    }

    private void cerrarSocket() {
        cerrada = true;
        try { socket.close(); } catch (IOException ignorada) { }
    }

    private static int entero(String x, int porDefecto) {
        try { return Integer.parseInt(x.trim()); } catch (Exception e) { return porDefecto; }
    }
    private static long enteroLargo(String x, long porDefecto) {
        try { return Long.parseLong(x.trim()); } catch (Exception e) { return porDefecto; }
    }
    private static double decimal(String x, double porDefecto) {
        try { double valor = Double.parseDouble(x.trim()); return Double.isFinite(valor) ? valor : porDefecto; }
        catch (Exception e) { return porDefecto; }
    }
}
