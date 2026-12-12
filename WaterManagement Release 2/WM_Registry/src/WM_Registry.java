import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * WM_Registry: API REST segura (HTTPS/TLS) para el alta, baja y autenticación de Watering Stations.
 *
 * Endpoints:
 *   GET    /api/registry/ws                     Listado de WS en el registro
 *   PUT    /api/registry/ws/{id}                Alta / renovación de credenciales
 *   GET    /api/registry/ws/{id}                Consulta del registro de una WS
 *   POST   /api/registry/ws/{id}/authenticate   Verifica las credenciales de una WS
 *   DELETE /api/registry/ws/{id}                Baja lógica de la WS e invalidación de claves
 *
 * La tabla WS se comparte con WM_Central y WM_API_Central. El token (credencial) se devuelve
 * una sola vez durante el alta por el canal cifrado HTTPS; en SQLite solo se almacena su
 * hash SHA-256 (credencial_hash), nunca la credencial en claro.
 */
public final class WM_Registry {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<Map<String, Object>>() { };
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int MAX_BODY_BYTES = 8192;

    private final RegistryStore store;
    private final HttpsServer server;

    private WM_Registry(String host, int port, String dbPath, String keyStorePath, char[] keyStorePassword)
            throws Exception {
        this.store = new RegistryStore(dbPath);
        asegurarKeystoreAutofirmado(keyStorePath, keyStorePassword);
        SSLContext sslContext = crearContextoSSL(keyStorePath, keyStorePassword);
        this.server = HttpsServer.create(new InetSocketAddress(host, port), 0);
        this.server.setHttpsConfigurator(new HttpsConfigurator(sslContext) {
            @Override
            public void configure(com.sun.net.httpserver.HttpsParameters params) {
                SSLParameters ssl = getSSLContext().getDefaultSSLParameters();
                ssl.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
                params.setSSLParameters(ssl);
            }
        });
        this.server.createContext("/api/registry/", new RegistryHandler(store));
        this.server.setExecutor(Executors.newFixedThreadPool(8));
    }

    public static void main(String[] args) {
        String host = env("WM_REGISTRY_HOST", "0.0.0.0");
        int port = args.length >= 1 ? parsePort(args[0], 8443) : envInt("WM_REGISTRY_PORT", 8443);
        String dbPath = args.length >= 2 ? args[1].trim() : env("WM_DB_PATH", buscarRutaBaseDatos());
        String keyStorePath = args.length >= 3 ? args[2].trim() : env("WM_REGISTRY_KEYSTORE", "secrets/registry.p12");
        String password = args.length >= 4 ? args[3].trim() : env("WM_REGISTRY_KEYSTORE_PASSWORD", "wm-registry-2026");

        try {
            WM_Registry registry = new WM_Registry(host, port, dbPath, keyStorePath, password.toCharArray());
            Runtime.getRuntime().addShutdownHook(new Thread(registry::stop, "wm-registry-shutdown"));
            registry.start();
            System.out.println("====================================================");
            System.out.println("WM_Registry escuchando por HTTPS en https://" + host + ":" + port);
            System.out.println("SQLite compartida : " + dbPath);
            System.out.println("Keystore PKCS12   : " + Paths.get(keyStorePath).toAbsolutePath());
            System.out.println("Endpoints         : PUT/GET/DELETE /api/registry/ws/{id} | POST /api/registry/ws/{id}/authenticate");
            System.out.println("====================================================");
        } catch (Exception e) {
            System.err.println("No se pudo iniciar WM_Registry: " + e.getMessage());
            e.printStackTrace(System.err);
            System.exit(1);
        }
    }

    private void start() { server.start(); }

    private void stop() {
        server.stop(1);
        store.close();
    }

    /**
     * Si el keystore PKCS12 no existe o no se puede abrir con la contraseña actual,
     * genera automáticamente un certificado autofirmado RSA con keytool.
     */
    private static void asegurarKeystoreAutofirmado(String ruta, char[] password) throws Exception {
        Path path = Paths.get(ruta).toAbsolutePath().normalize();
        if (Files.isRegularFile(path)) {
            try (InputStream in = Files.newInputStream(path)) {
                KeyStore ks = KeyStore.getInstance("PKCS12");
                ks.load(in, password);
                return;
            } catch (Exception e) {
                throw new IllegalStateException("No se pudo abrir el almacén TLS existente.", e);
            }
        }
        Path parent = path.getParent();
        if (parent != null) Files.createDirectories(parent);

        String keytool = Paths.get(System.getProperty("java.home"), "bin",
                System.getProperty("os.name", "").toLowerCase().contains("win") ? "keytool.exe" : "keytool").toString();
        if (!new File(keytool).exists()) keytool = "keytool";

        ProcessBuilder pb = new ProcessBuilder(
                keytool, "-genkeypair",
                "-alias", "wm-registry",
                "-keyalg", "RSA",
                "-keysize", "2048",
                "-storetype", "PKCS12",
                "-keystore", path.toString(),
                "-storepass", new String(password),
                "-keypass", new String(password),
                "-validity", "3650",
                "-dname", "CN=wm-registry, OU=SD, O=WaterManagement, L=Alicante, C=ES",
                "-ext", env("WM_REGISTRY_CERT_SAN", "SAN=ip:127.0.0.1,dns:localhost")
        );
        pb.redirectErrorStream(true);
        Process p = pb.start();
        byte[] salida = p.getInputStream().readAllBytes();
        int code = p.waitFor();
        if (code != 0 || !Files.isRegularFile(path)) {
            throw new IllegalStateException("keytool falló al generar el keystore (" + code + "): "
                    + new String(salida, StandardCharsets.UTF_8));
        }
        System.out.println("Keystore HTTPS autofirmado generado correctamente: " + path);
    }

    private static SSLContext crearContextoSSL(String ruta, char[] password) throws Exception {
        Path path = Paths.get(ruta);
        if (!Files.isRegularFile(path)) {
            throw new IllegalArgumentException("No existe el keystore HTTPS: " + path.toAbsolutePath());
        }
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(path)) {
            keyStore.load(in, password);
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, password);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(kmf.getKeyManagers(), null, new SecureRandom());
        return context;
    }

    private static final class RegistryHandler implements HttpHandler {
        private final RegistryStore store;

        RegistryHandler(RegistryStore store) { this.store = store; }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String remoteIp = exchange.getRemoteAddress() != null && exchange.getRemoteAddress().getAddress() != null
                    ? exchange.getRemoteAddress().getAddress().getHostAddress()
                    : String.valueOf(exchange.getRemoteAddress());
            try {
                cors(exchange);
                String method = exchange.getRequestMethod().toUpperCase();
                if ("OPTIONS".equals(method)) {
                    exchange.sendResponseHeaders(204, -1);
                    return;
                }

                String[] parts = exchange.getRequestURI().getPath().split("/");
                // /api/registry/ws  o  /api/registry/ws/{id}  o  /api/registry/ws/{id}/authenticate
                if (parts.length < 4 || !"api".equals(parts[1]) || !"registry".equals(parts[2])
                        || !"ws".equals(parts[3])) {
                    send(exchange, 404, error("Ruta no encontrada"));
                    return;
                }

                if (parts.length == 4) {
                    if (!"GET".equals(method)) { methodNotAllowed(exchange, "GET"); return; }
                    int credentialWsId = parseCredentialWsId(exchange);
                    if (credentialWsId <= 0 || store.autenticar(credentialWsId, bearer(exchange)) != null) {
                        send(exchange, 403, error("Se requiere una credencial válida de WS (Bearer y X-WS-ID)."));
                        return;
                    }
                    send(exchange, 200, store.listar());
                    return;
                }

                int wsId;
                try { wsId = Integer.parseInt(parts[4]); }
                catch (NumberFormatException e) { send(exchange, 400, error("El ID de WS debe ser un entero")); return; }
                if (wsId <= 0) { send(exchange, 400, error("El ID de WS debe ser positivo")); return; }

                boolean authenticateRoute = parts.length == 6 && "authenticate".equals(parts[5]);
                if (parts.length > 6 || (parts.length == 6 && !authenticateRoute)) {
                    send(exchange, 404, error("Ruta no encontrada"));
                    return;
                }

                if (authenticateRoute) {
                    if (!"POST".equals(method)) { methodNotAllowed(exchange, "POST"); return; }
                    Map<String, Object> body = readJson(exchange);
                    String credential = stringValue(body.get("credential"));
                    if (credential == null || credential.isEmpty()) {
                        send(exchange, 400, error("Falta el campo credential"));
                        return;
                    }
                    String motivo = store.autenticar(wsId, credential);
                    boolean valid = motivo == null;
                    store.auditar("WS " + wsId, remoteIp,
                            valid ? "AUTENTICACION_REGISTRY_OK" : "AUTENTICACION_REGISTRY_FALLIDA",
                            valid ? "Credencial verificada en WM_Registry."
                                    : "Autenticación denegada en WM_Registry: " + motivo);
                    Map<String, Object> response = new LinkedHashMap<>();
                    response.put("authenticated", valid);
                    response.put("wsId", wsId);
                    if (motivo != null) response.put("reason", motivo);
                    send(exchange, valid ? 200 : 401, response);
                    return;
                }

                if ("PUT".equals(method)) {
                    Map<String, Object> body = readJson(exchange);
                    String location = stringValue(body.get("location"));
                    if (location == null || location.trim().isEmpty() || location.length() > 200) {
                        send(exchange, 400, error("location es obligatorio y debe tener como máximo 200 caracteres"));
                        return;
                    }
                    String credential = generarCredencial();
                    String credentialHash = hash(credential);
                    String expira;
                    synchronized (store) {
                        String reason = store.autenticar(wsId, bearer(exchange));
                        if (reason != null && !"WS_NO_REGISTRADA".equals(reason) && !"TOKEN_CADUCADO".equals(reason)) {
                            send(exchange, 403, error("Se requiere la credencial de la estación."));
                            return;
                        }
                        expira = store.registrar(wsId, location.trim(), credentialHash);
                    }
                    store.auditar("WS " + wsId, remoteIp, "ALTA_WS_REGISTRY",
                            "Estación registrada en WM_Registry con ubicación '" + location.trim()
                                    + "' y credencial emitida (caduca en " + expira + ").");
                    System.out.println("[WM_Registry] Alta WS " + wsId + " (" + location.trim()
                            + ") desde " + remoteIp);
                    Map<String, Object> response = new LinkedHashMap<>();
                    response.put("registered", true);
                    response.put("wsId", wsId);
                    response.put("location", location.trim());
                    response.put("credential", credential);

                    response.put("expiresAt", expira);
                    response.put("message", "Guarde esta credencial: solo se devuelve durante el alta y caduca en " + expira);
                    send(exchange, 201, response);
                    return;
                }

                if ("GET".equals(method)) {
                    if (store.autenticar(wsId, bearer(exchange)) != null) {
                        send(exchange, 403, error("Credencial no válida."));
                        return;
                    }
                    Map<String, Object> ws = store.consultar(wsId);
                    if (ws == null) { send(exchange, 404, error("WS no registrada")); return; }
                    send(exchange, 200, ws);
                    return;
                }

                if ("DELETE".equals(method)) {
                    boolean removed;
                    synchronized (store) {
                        if (store.autenticar(wsId, bearer(exchange)) != null) {
                            send(exchange, 403, error("Credencial no válida."));
                            return;
                        }
                        removed = store.darDeBaja(wsId);
                    }
                    if (!removed) { send(exchange, 404, error("WS no encontrada")); return; }
                    store.auditar("WS " + wsId, remoteIp, "BAJA_WS_REGISTRY",
                            "Estación dada de baja en WM_Registry; credenciales y clave simétrica invalidadas.");
                    System.out.println("[WM_Registry] Baja WS " + wsId + " desde " + remoteIp);
                    Map<String, Object> response = new LinkedHashMap<>();
                    response.put("registered", false);
                    response.put("wsId", wsId);
                    response.put("message", "WS dada de baja");
                    send(exchange, 200, response);
                    return;
                }

                methodNotAllowed(exchange, "GET, PUT, DELETE");
            } catch (IllegalArgumentException e) {
                send(exchange, 400, error(e.getMessage()));
            } catch (Exception e) {
                System.err.println("Error en WM_Registry: " + e.getMessage());
                send(exchange, 500, error("Error interno del Registry"));
            } finally {
                exchange.close();
            }
        }

        private static String bearer(HttpExchange exchange) {
            String header = exchange.getRequestHeaders().getFirst("Authorization");
            return header != null && header.startsWith("Bearer ") ? header.substring(7) : "";
        }

        private static int parseCredentialWsId(HttpExchange exchange) {
            String header = exchange.getRequestHeaders().getFirst("X-WS-ID");
            if (header == null) return -1;
            try {
                int id = Integer.parseInt(header.trim());
                return id > 0 ? id : -1;
            } catch (NumberFormatException e) {
                return -1;
            }
        }

        private static void cors(HttpExchange exchange) {
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, PUT, POST, DELETE, OPTIONS");
            exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-WS-ID");
        }

        private static Map<String, Object> readJson(HttpExchange exchange) throws IOException {
            byte[] bytes = readLimited(exchange.getRequestBody(), MAX_BODY_BYTES);
            if (bytes.length == 0) throw new IllegalArgumentException("El cuerpo JSON es obligatorio");
            try { return JSON.readValue(bytes, MAP_TYPE); }
            catch (Exception e) { throw new IllegalArgumentException("JSON no válido"); }
        }

        private static byte[] readLimited(InputStream in, int max) throws IOException {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[1024];
            int read;
            while ((read = in.read(buffer)) != -1) {
                if (out.size() + read > max) throw new IllegalArgumentException("Cuerpo demasiado grande");
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        }

        private static String stringValue(Object value) {
            return value == null ? null : String.valueOf(value);
        }

        private static void methodNotAllowed(HttpExchange exchange, String allowed) throws IOException {
            exchange.getResponseHeaders().set("Allow", allowed);
            send(exchange, 405, error("Método no permitido"));
        }

        private static Map<String, Object> error(String message) {
            Map<String, Object> response = new LinkedHashMap<>();
            response.put("error", message == null ? "Error" : message);
            return response;
        }

        private static void send(HttpExchange exchange, int status, Object response) throws IOException {
            byte[] bytes = JSON.writeValueAsBytes(response);
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    /** Acceso SQLite sincronizado porque se comparte una única conexión entre peticiones. */
    private static final class RegistryStore {
        private final Connection connection;

        RegistryStore(String dbPath) throws SQLException, IOException {
            Path path = Paths.get(dbPath);
            Path parent = path.toAbsolutePath().getParent();
            if (parent != null) Files.createDirectories(parent);
            connection = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
            try (Statement st = connection.createStatement()) {
                st.execute("PRAGMA busy_timeout=5000");
                st.execute("PRAGMA journal_mode=WAL");
                st.execute("PRAGMA foreign_keys=ON");
                st.execute("CREATE TABLE IF NOT EXISTS WS ("
                        + "id_ws INTEGER PRIMARY KEY, "
                        + "ubicacion TEXT NOT NULL, "
                        + "ultima_conexion TEXT, "
                        + "estado TEXT NOT NULL DEFAULT 'DESCONECTADA', "
                        + "cant_agua REAL NOT NULL DEFAULT 0, "
                        + "credencial_hash TEXT, "
                        + "credencial_expira TEXT, "
                        + "registrada INTEGER NOT NULL DEFAULT 0, "
                        + "clave_simetrica TEXT, "
                        + "clave_revocada INTEGER NOT NULL DEFAULT 0, "
                        + "alerta_clima INTEGER NOT NULL DEFAULT 0, "
                        + "motivo_clima TEXT)");
                st.execute("CREATE TABLE IF NOT EXISTS Auditoria ("
                        + "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                        + "fecha_hora TEXT NOT NULL, "
                        + "actor TEXT NOT NULL, "
                        + "ip_origen TEXT NOT NULL, "
                        + "accion TEXT NOT NULL, "
                        + "descripcion TEXT NOT NULL)");
            }
            ensureColumn("credencial_hash", "TEXT");
            ensureColumn("credencial_expira", "TEXT");
            ensureColumn("registrada", "INTEGER NOT NULL DEFAULT 0");
            ensureColumn("clave_simetrica", "TEXT");
            ensureColumn("clave_revocada", "INTEGER NOT NULL DEFAULT 0");
            ensureColumn("alerta_clima", "INTEGER NOT NULL DEFAULT 0");
            ensureColumn("motivo_clima", "TEXT");
        }

        private void ensureColumn(String name, String definition) throws SQLException {
            boolean found = false;
            try (Statement st = connection.createStatement(); ResultSet rs = st.executeQuery("PRAGMA table_info(WS)")) {
                while (rs.next()) if (name.equalsIgnoreCase(rs.getString("name"))) found = true;
            }
            if (!found) try (Statement st = connection.createStatement()) {
                st.execute("ALTER TABLE WS ADD COLUMN " + name + " " + definition);
            }
        }

        synchronized String registrar(int id, String location, String credentialHash) throws SQLException {
            String now = Instant.now().toString();
            String expira = credencialExpira().toString();
            String sql = "INSERT INTO WS(id_ws,ubicacion,ultima_conexion,estado,cant_agua,credencial_hash,credencial_expira,registrada,clave_simetrica,clave_revocada) "
                    + "VALUES(?,?,?,'DESCONECTADA',0,?,?,1,NULL,0) "
                    + "ON CONFLICT(id_ws) DO UPDATE SET ubicacion=excluded.ubicacion, "
                    + "ultima_conexion=excluded.ultima_conexion, credencial_hash=excluded.credencial_hash, "
                    + "credencial_expira=excluded.credencial_expira, "
                    + "registrada=1, clave_simetrica=NULL, clave_revocada=0, estado='DESCONECTADA'";
            try (PreparedStatement ps = connection.prepareStatement(sql)) {
                ps.setInt(1, id);
                ps.setString(2, location);
                ps.setString(3, now);
                ps.setString(4, credentialHash);
                ps.setString(5, expira);
                ps.executeUpdate();
            }
            return expira;
        }

        /** Fecha de expiración de las credenciales emitidas (token caducable). */
        private static Instant credencialExpira() {
            long horas = 24;
            try { horas = Long.parseLong(env("WM_REGISTRY_TOKEN_TTL_HOURS", "24").trim()); }
            catch (NumberFormatException ignorada) { }
            if (horas <= 0) horas = 24;
            return Instant.now().plus(Duration.ofHours(horas));
        }

        /** Devuelve null si la credencial es válida, o un motivo de fallo en caso contrario. */
        synchronized String autenticar(int id, String credential) throws Exception {
            String expected = null;
            String expira = null;
            try (PreparedStatement ps = connection.prepareStatement(
                    "SELECT credencial_hash, credencial_expira FROM WS WHERE id_ws=? AND registrada=1")) {
                ps.setInt(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        expected = rs.getString("credencial_hash");
                        expira = rs.getString("credencial_expira");
                    }
                }
            }
            if (expected == null) return "WS_NO_REGISTRADA";
            if (!MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8), hash(credential).getBytes(StandardCharsets.UTF_8))) return "CREDENCIAL_INVALIDA";
            if (expira != null && !expira.trim().isEmpty()) {
                try {
                    if (Instant.parse(expira.trim()).isBefore(Instant.now())) return "TOKEN_CADUCADO";
                } catch (Exception e) {
                    return "TOKEN_CADUCADO";
                }
            }
            return null;
        }

        synchronized Map<String, Object> consultar(int id) throws SQLException {
            try (PreparedStatement ps = connection.prepareStatement(
                    "SELECT id_ws,ubicacion,estado,registrada,ultima_conexion,clave_revocada FROM WS WHERE id_ws=?")) {
                ps.setInt(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return null;
                    Map<String, Object> response = new LinkedHashMap<>();
                    response.put("wsId", rs.getInt("id_ws"));
                    response.put("location", rs.getString("ubicacion"));
                    response.put("state", rs.getString("estado"));
                    response.put("registered", rs.getInt("registrada") == 1);
                    response.put("keyRevoked", rs.getInt("clave_revocada") == 1);
                    response.put("lastConnection", rs.getString("ultima_conexion"));
                    return response;
                }
            }
        }

        synchronized List<Map<String, Object>> listar() throws SQLException {
            List<Map<String, Object>> list = new ArrayList<>();
            try (Statement st = connection.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT id_ws,ubicacion,estado,registrada,ultima_conexion,clave_revocada FROM WS ORDER BY id_ws")) {
                while (rs.next()) {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("wsId", rs.getInt("id_ws"));
                    item.put("location", rs.getString("ubicacion"));
                    item.put("state", rs.getString("estado"));
                    item.put("registered", rs.getInt("registrada") == 1);
                    item.put("keyRevoked", rs.getInt("clave_revocada") == 1);
                    item.put("lastConnection", rs.getString("ultima_conexion"));
                    list.add(item);
                }
            }
            return list;
        }

        synchronized boolean darDeBaja(int id) throws SQLException {
            try (PreparedStatement ps = connection.prepareStatement(
                    "UPDATE WS SET registrada=0, credencial_hash=NULL, clave_simetrica=NULL, clave_revocada=0, estado='DESCONECTADA' WHERE id_ws=?")) {
                ps.setInt(1, id);
                return ps.executeUpdate() > 0;
            }
        }

        synchronized void auditar(String actor, String ipOrigen, String accion, String descripcion) {
            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO Auditoria(fecha_hora,actor,ip_origen,accion,descripcion) VALUES(?,?,?,?,?)")) {
                ps.setString(1, Instant.now().toString());
                ps.setString(2, actor);
                ps.setString(3, ipOrigen == null ? "-" : ipOrigen);
                ps.setString(4, accion);
                ps.setString(5, descripcion);
                ps.executeUpdate();
            } catch (SQLException e) {
                System.err.println("Error registrando auditoría en WM_Registry: " + e.getMessage());
            }
        }

        synchronized void close() {
            try { connection.close(); } catch (SQLException e) {
                System.err.println("Error cerrando SQLite de WM_Registry: " + e.getMessage());
            }
        }
    }

    private static String generarCredencial() {
        byte[] token = new byte[32];
        RANDOM.nextBytes(token);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(token);
    }

    private static String hash(String value) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        StringBuilder hex = new StringBuilder(digest.length * 2);
        for (byte b : digest) hex.append(String.format("%02x", b & 0xff));
        return hex.toString();
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.trim().isEmpty() ? fallback : value.trim();
    }

    private static int envInt(String name, int fallback) {
        try { return Integer.parseInt(env(name, Integer.toString(fallback))); }
        catch (NumberFormatException e) { return fallback; }
    }

    private static int parsePort(String s, int fallback) {
        try { return Integer.parseInt(s.trim()); }
        catch (NumberFormatException e) { return fallback; }
    }

    private static String buscarRutaBaseDatos() {
        String[] candidatas = {
                "database/watermanagement.db",
                "../database/watermanagement.db",
                "../../database/watermanagement.db"
        };
        for (String candidata : candidatas) {
            if (Files.isRegularFile(Paths.get(candidata))) return candidata;
        }
        return candidatas[0];
    }
}
