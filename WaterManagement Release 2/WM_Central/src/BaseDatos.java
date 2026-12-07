import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Capa SQLite compartida por los hilos y servicios; los métodos están sincronizados. */
public final class BaseDatos implements AutoCloseable {
    private final Connection conexion;
    private final Path ficheroAuditoria;

    public BaseDatos(String rutaBD) {
        try {
            Path ruta = Paths.get(rutaBD);
            Path padre = ruta.toAbsolutePath().getParent();
            if (padre != null) Files.createDirectories(padre);

            String auditEnv = System.getenv("WM_AUDIT_LOG_PATH");
            this.ficheroAuditoria = Paths.get(auditEnv == null || auditEnv.trim().isEmpty()
                    ? "logs/auditoria.log" : auditEnv.trim());
            if (this.ficheroAuditoria.toAbsolutePath().getParent() != null) {
                Files.createDirectories(this.ficheroAuditoria.toAbsolutePath().getParent());
            }

            conexion = DriverManager.getConnection("jdbc:sqlite:" + rutaBD);
            try (Statement s = conexion.createStatement()) {
                s.execute("PRAGMA busy_timeout=5000");
                s.execute("PRAGMA journal_mode=WAL");
                s.execute("PRAGMA foreign_keys=ON");
                s.execute("CREATE TABLE IF NOT EXISTS WS ("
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
                s.execute("CREATE TABLE IF NOT EXISTS Operario (id_operario INTEGER PRIMARY KEY, nombre TEXT NOT NULL)");
                s.execute("CREATE TABLE IF NOT EXISTS SolicitudRiego ("
                        + "request_id TEXT PRIMARY KEY, "
                        + "operator_id INTEGER NOT NULL, "
                        + "ws_id INTEGER NOT NULL, "
                        + "duration_seconds INTEGER NOT NULL, "
                        + "status TEXT NOT NULL, "
                        + "terminal_event TEXT, "
                        + "terminal_sent INTEGER NOT NULL DEFAULT 0, "
                        + "created_at TEXT NOT NULL, "
                        + "updated_at TEXT NOT NULL)");
                s.execute("CREATE TABLE IF NOT EXISTS AlertaClima ("
                        + "ciudad TEXT PRIMARY KEY, "
                        + "alerta INTEGER NOT NULL DEFAULT 0, "
                        + "motivo TEXT, "
                        + "temperatura REAL, "
                        + "lluvia INTEGER NOT NULL DEFAULT 0, "
                        + "actualizado TEXT)");
                s.execute("CREATE TABLE IF NOT EXISTS Auditoria ("
                        + "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                        + "fecha_hora TEXT NOT NULL, "
                        + "actor TEXT NOT NULL, "
                        + "ip_origen TEXT NOT NULL, "
                        + "accion TEXT NOT NULL, "
                        + "descripcion TEXT NOT NULL)");
            }
            asegurarColumna("WS", "ultima_conexion", "TEXT");
            asegurarColumna("WS", "estado", "TEXT NOT NULL DEFAULT 'DESCONECTADA'");
            asegurarColumna("WS", "cant_agua", "REAL NOT NULL DEFAULT 0");
            asegurarColumna("WS", "credencial_hash", "TEXT");
            asegurarColumna("WS", "credencial_expira", "TEXT");
            asegurarColumna("WS", "registrada", "INTEGER NOT NULL DEFAULT 0");
            asegurarColumna("WS", "clave_simetrica", "TEXT");
            asegurarColumna("WS", "clave_revocada", "INTEGER NOT NULL DEFAULT 0");
            asegurarColumna("WS", "alerta_clima", "INTEGER NOT NULL DEFAULT 0");
            asegurarColumna("WS", "motivo_clima", "TEXT");
            asegurarColumna("SolicitudRiego", "terminal_event", "TEXT");
            asegurarColumna("SolicitudRiego", "terminal_sent", "INTEGER NOT NULL DEFAULT 0");
            System.out.println("Conectado con la base de datos SQLite: " + rutaBD);
        } catch (Exception e) {
            throw new IllegalStateException("No se pudo abrir o preparar la base de datos SQLite: " + e.getMessage(), e);
        }
    }

    private void asegurarColumna(String tabla, String columna, String definicion) throws SQLException {
        boolean encontrada = false;
        try (Statement s = conexion.createStatement(); ResultSet rs = s.executeQuery("PRAGMA table_info(" + tabla + ")")) {
            while (rs.next()) if (columna.equalsIgnoreCase(rs.getString("name"))) encontrada = true;
        }
        if (!encontrada) try (Statement s = conexion.createStatement()) {
            s.execute("ALTER TABLE " + tabla + " ADD COLUMN " + columna + " " + definicion);
        }
    }

    public synchronized boolean registrarOActualizarWS(int id, String ubicacion) {
        if (id <= 0 || ubicacion == null || ubicacion.trim().isEmpty()) return false;
        if (existeWS(id)) {
            try (PreparedStatement ps = conexion.prepareStatement("UPDATE WS SET ubicacion=?, ultima_conexion=? WHERE id_ws=?")) {
                ps.setString(1, ubicacion.trim()); ps.setString(2, Instant.now().toString()); ps.setInt(3, id);
                ps.executeUpdate(); return true;
            } catch (SQLException e) { System.err.println("Error actualizando WS: " + e.getMessage()); return false; }
        }
        return registrarWS(id, ubicacion);
    }

    public synchronized boolean registrarWS(int id, String ubicacion) {
        String sql = "INSERT INTO WS (id_ws, ubicacion, ultima_conexion, estado, cant_agua) VALUES (?, ?, ?, 'DESCONECTADA', 0)";
        try (PreparedStatement ps = conexion.prepareStatement(sql)) {
            ps.setInt(1, id); ps.setString(2, ubicacion); ps.setString(3, Instant.now().toString());
            ps.executeUpdate(); return true;
        } catch (SQLException e) { System.err.println("Error registrando WS: " + e.getMessage()); return false; }
    }

    public synchronized boolean existeWS(int id) {
        try (PreparedStatement ps = conexion.prepareStatement("SELECT 1 FROM WS WHERE id_ws=?")) {
            ps.setInt(1, id); try (ResultSet rs = ps.executeQuery()) { return rs.next(); }
        } catch (SQLException e) { System.err.println("Error buscando WS: " + e.getMessage()); return false; }
    }

    public synchronized boolean estaRegistradaEnRegistry(int id) {
        try (PreparedStatement ps = conexion.prepareStatement(
                "SELECT registrada, credencial_hash FROM WS WHERE id_ws=?")) {
            ps.setInt(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                String hash = rs.getString("credencial_hash");
                return rs.getInt("registrada") == 1 && hash != null && !hash.trim().isEmpty();
            }
        } catch (SQLException e) {
            System.err.println("Error comprobando registro en WM_Registry: " + e.getMessage());
            return false;
        }
    }

    public synchronized String obtenerCredencialHash(int id) {
        try (PreparedStatement ps = conexion.prepareStatement(
                "SELECT credencial_hash FROM WS WHERE id_ws=? AND registrada=1")) {
            ps.setInt(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                String h = rs.getString("credencial_hash");
                return h == null || h.trim().isEmpty() ? null : h.trim();
            }
        } catch (SQLException e) {
            System.err.println("Error leyendo credencial_hash de WS: " + e.getMessage());
            return null;
        }
    }

    /** Indica si la credencial emitida por WM_Registry para esta WS ya ha caducado. */
    public synchronized boolean credencialCaducada(int id) {
        try (PreparedStatement ps = conexion.prepareStatement(
                "SELECT credencial_expira FROM WS WHERE id_ws=? AND registrada=1")) {
            ps.setInt(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                String expira = rs.getString("credencial_expira");
                if (expira == null || expira.trim().isEmpty()) return false;
                try {
                    return Instant.parse(expira.trim()).isBefore(Instant.now());
                } catch (Exception e) {
                    return true; // fecha ilegible => tratar como caducada
                }
            }
        } catch (SQLException e) {
            System.err.println("Error comprobando caducidad de credencial de WS: " + e.getMessage());
            return false;
        }
    }

    public synchronized boolean guardarClaveSimetrica(int id, String claveSimetrica) {
        try (PreparedStatement ps = conexion.prepareStatement(
                "UPDATE WS SET clave_simetrica=?, clave_revocada=0, ultima_conexion=? WHERE id_ws=?")) {
            ps.setString(1, claveSimetrica);
            ps.setString(2, Instant.now().toString());
            ps.setInt(3, id);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            System.err.println("Error guardando clave simétrica de WS: " + e.getMessage());
            return false;
        }
    }

    public synchronized String obtenerClaveSimetrica(int id) {
        try (PreparedStatement ps = conexion.prepareStatement(
                "SELECT clave_simetrica, clave_revocada FROM WS WHERE id_ws=?")) {
            ps.setInt(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                if (rs.getInt("clave_revocada") != 0) return null;
                String k = rs.getString("clave_simetrica");
                return k == null || k.trim().isEmpty() ? null : k.trim();
            }
        } catch (SQLException e) {
            System.err.println("Error obteniendo clave simétrica de WS: " + e.getMessage());
            return null;
        }
    }

    public synchronized boolean revocarClaveSimetrica(int id) {
        try (PreparedStatement ps = conexion.prepareStatement(
                "UPDATE WS SET clave_simetrica=NULL, clave_revocada=1, estado='FUERA_SERVICIO', ultima_conexion=? WHERE id_ws=?")) {
            ps.setString(1, Instant.now().toString());
            ps.setInt(2, id);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            System.err.println("Error revocando clave simétrica de WS: " + e.getMessage());
            return false;
        }
    }

    public synchronized boolean actualizarEstadoAlertaClimaWS(int id, boolean alerta, String motivo) {
        try (PreparedStatement ps = conexion.prepareStatement(
                "UPDATE WS SET alerta_clima=?, motivo_clima=? WHERE id_ws=?")) {
            ps.setInt(1, alerta ? 1 : 0);
            ps.setString(2, motivo);
            ps.setInt(3, id);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            System.err.println("Error actualizando alerta_clima en WS: " + e.getMessage());
            return false;
        }
    }

    public synchronized List<Map<String, Object>> listarAlertasClima() {
        List<Map<String, Object>> items = new ArrayList<>();
        try (Statement s = conexion.createStatement();
             ResultSet rs = s.executeQuery(
                     "SELECT ciudad, alerta, motivo, temperatura, lluvia, actualizado FROM AlertaClima ORDER BY ciudad")) {
            while (rs.next()) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("ciudad", rs.getString("ciudad"));
                m.put("alerta", rs.getInt("alerta") != 0);
                m.put("motivo", rs.getString("motivo"));
                m.put("temperatura", rs.getDouble("temperatura"));
                m.put("lluvia", rs.getInt("lluvia") != 0);
                m.put("actualizado", rs.getString("actualizado"));
                items.add(m);
            }
        } catch (SQLException e) {
            System.err.println("Error listando alertas climáticas: " + e.getMessage());
        }
        return items;
    }

    public synchronized void registrarAuditoria(String actor, String ipOrigen, String accion, String descripcion) {
        String ahora = Instant.now().toString();
        String quien = actor == null || actor.trim().isEmpty() ? "SISTEMA" : actor.trim();
        String desde = ipOrigen == null || ipOrigen.trim().isEmpty() ? "local" : ipOrigen.trim();
        String que = accion == null || accion.trim().isEmpty() ? "EVENTO" : accion.trim();
        String detalle = descripcion == null ? "" : descripcion.trim();

        try (PreparedStatement ps = conexion.prepareStatement(
                "INSERT INTO Auditoria(fecha_hora,actor,ip_origen,accion,descripcion) VALUES(?,?,?,?,?)")) {
            ps.setString(1, ahora);
            ps.setString(2, quien);
            ps.setString(3, desde);
            ps.setString(4, que);
            ps.setString(5, detalle);
            ps.executeUpdate();
        } catch (SQLException e) {
            System.err.println("Error guardando auditoría en SQLite: " + e.getMessage());
        }

        String linea = String.format("[%s] | QUIEN=%s | DESDE=%s | ACCION=%s | DETALLE=%s",
                ahora, quien, desde, que, detalle);
        System.out.println("[AUDITORIA] " + linea);
        try (BufferedWriter w = Files.newBufferedWriter(ficheroAuditoria, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
            w.write(linea);
            w.newLine();
        } catch (Exception e) {
            System.err.println("Error escribiendo fichero de auditoría: " + e.getMessage());
        }
    }

    public synchronized List<Map<String, Object>> listarAuditoria(int limite) {
        List<Map<String, Object>> items = new ArrayList<>();
        String sql = "SELECT id, fecha_hora, actor, ip_origen, accion, descripcion FROM Auditoria ORDER BY id DESC LIMIT ?";
        try (PreparedStatement ps = conexion.prepareStatement(sql)) {
            ps.setInt(1, Math.max(1, limite));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("id", rs.getInt("id"));
                    m.put("fechaHora", rs.getString("fecha_hora"));
                    m.put("actor", rs.getString("actor"));
                    m.put("ipOrigen", rs.getString("ip_origen"));
                    m.put("accion", rs.getString("accion"));
                    m.put("descripcion", rs.getString("descripcion"));
                    items.add(m);
                }
            }
        } catch (SQLException e) {
            System.err.println("Error listando auditoría: " + e.getMessage());
        }
        return items;
    }

    public synchronized boolean buscarWS(int id) {
        Map<String, Object> ws = obtenerWS(id);
        if (ws == null) return false;
        System.out.println("WS encontrada: ID=" + ws.get("wsId") + " | Ubicación=" + ws.get("location") +
                " | Estado=" + ws.get("state") + " | Agua=" + ws.get("volumeLitres"));
        return true;
    }

    public synchronized Map<String, Object> obtenerWS(int id) {
        String sql = "SELECT id_ws, ubicacion, ultima_conexion, estado, cant_agua, credencial_hash, "
                + "registrada, clave_simetrica, clave_revocada, alerta_clima, motivo_clima FROM WS WHERE id_ws=?";
        try (PreparedStatement ps = conexion.prepareStatement(sql)) {
            ps.setInt(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                return mapearFilaWS(rs);
            }
        } catch (SQLException e) {
            System.err.println("Error consultando WS: " + e.getMessage());
            return null;
        }
    }

    public synchronized List<Map<String, Object>> listarWS() {
        List<Map<String, Object>> items = new ArrayList<>();
        String sql = "SELECT id_ws, ubicacion, ultima_conexion, estado, cant_agua, credencial_hash, "
                + "registrada, clave_simetrica, clave_revocada, alerta_clima, motivo_clima FROM WS ORDER BY id_ws";
        try (Statement s = conexion.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            while (rs.next()) {
                items.add(mapearFilaWS(rs));
            }
        } catch (SQLException e) {
            System.err.println("Error listando WS: " + e.getMessage());
        }
        return items;
    }

    private static Map<String, Object> mapearFilaWS(ResultSet rs) throws SQLException {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("wsId", rs.getInt("id_ws"));
        m.put("location", rs.getString("ubicacion"));
        m.put("lastConnection", rs.getString("ultima_conexion"));
        String st = rs.getString("estado");
        m.put("state", st);
        m.put("volumeLitres", rs.getDouble("cant_agua"));
        m.put("available", "ACTIVADA".equalsIgnoreCase(st));
        m.put("registrada", rs.getInt("registrada") == 1);
        m.put("credencialHash", rs.getString("credencial_hash"));
        m.put("claveSimetrica", rs.getString("clave_simetrica"));
        m.put("claveRevocada", rs.getInt("clave_revocada") == 1);
        m.put("alertaClima", rs.getInt("alerta_clima") == 1);
        m.put("motivoClima", rs.getString("motivo_clima"));
        return m;
    }

    public synchronized List<Map<String, Object>> listarWSDisponibles() {
        List<Map<String, Object>> items = new ArrayList<>();
        try (PreparedStatement ps = conexion.prepareStatement("SELECT id_ws, ubicacion, estado FROM WS WHERE UPPER(estado)='ACTIVADA' ORDER BY id_ws"); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("wsId", rs.getInt("id_ws")); m.put("location", rs.getString("ubicacion"));
                m.put("state", rs.getString("estado")); m.put("available", true); items.add(m);
            }
        } catch (SQLException e) { System.err.println("Error listando WS disponibles: " + e.getMessage()); }
        return items;
    }

    public synchronized boolean actualizarEstadoWS(int id, String estado) {
        try (PreparedStatement ps = conexion.prepareStatement("UPDATE WS SET estado=?, ultima_conexion=? WHERE id_ws=?")) {
            ps.setString(1, estado); ps.setString(2, Instant.now().toString()); ps.setInt(3, id); return ps.executeUpdate() > 0;
        } catch (SQLException e) { System.err.println("Error actualizando estado de WS: " + e.getMessage()); return false; }
    }

    public synchronized boolean actualizarAguaWS(int id, double cantidad) {
        try (PreparedStatement ps = conexion.prepareStatement("UPDATE WS SET cant_agua=MAX(cant_agua,?), ultima_conexion=? WHERE id_ws=?")) {
            ps.setDouble(1, Math.max(0, cantidad)); ps.setString(2, Instant.now().toString()); ps.setInt(3, id); return ps.executeUpdate() > 0;
        } catch (SQLException e) { System.err.println("Error actualizando volumen de WS: " + e.getMessage()); return false; }
    }

    public synchronized void desconectarTodasWS() {
        try (PreparedStatement ps = conexion.prepareStatement("UPDATE WS SET estado='DESCONECTADA'")) {
            ps.executeUpdate(); System.out.println("Las WS registradas quedan DESCONECTADAS hasta que se reconecten y reporten su salud.");
        } catch (SQLException e) { System.err.println("Error marcando WS desconectadas: " + e.getMessage()); }
    }

    public synchronized boolean registrarOperario(int id, String nombre) {
        if (id <= 0 || nombre == null || nombre.trim().isEmpty()) return false;
        try (PreparedStatement ps = conexion.prepareStatement("INSERT INTO Operario (id_operario, nombre) VALUES (?, ?)")) {
            ps.setInt(1, id); ps.setString(2, nombre.trim()); ps.executeUpdate(); return true;
        } catch (SQLException e) { System.err.println("Error registrando operario: " + e.getMessage()); return false; }
    }

    public synchronized boolean existeOperario(int id) {
        try (PreparedStatement ps = conexion.prepareStatement("SELECT 1 FROM Operario WHERE id_operario=?")) {
            ps.setInt(1, id); try (ResultSet rs = ps.executeQuery()) { return rs.next(); }
        } catch (SQLException e) { System.err.println("Error buscando operario: " + e.getMessage()); return false; }
    }

    public synchronized boolean buscarOperario(int id) {
        try (PreparedStatement ps = conexion.prepareStatement("SELECT id_operario,nombre FROM Operario WHERE id_operario=?")) {
            ps.setInt(1, id); try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                System.out.println("Operario " + rs.getInt("id_operario") + " | Nombre: " + rs.getString("nombre")); return true;
            }
        } catch (SQLException e) { System.err.println("Error buscando operario: " + e.getMessage()); return false; }
    }

    public synchronized List<Map<String, Object>> listarOperarios() {
        List<Map<String, Object>> items = new ArrayList<>();
        try (Statement s = conexion.createStatement(); ResultSet rs = s.executeQuery("SELECT id_operario,nombre FROM Operario ORDER BY id_operario")) {
            while (rs.next()) { Map<String,Object> m=new LinkedHashMap<>(); m.put("operatorId",rs.getInt("id_operario")); m.put("name",rs.getString("nombre")); items.add(m); }
        } catch (SQLException e) { System.err.println("Error listando operarios: " + e.getMessage()); }
        return items;
    }

    public synchronized boolean guardarSolicitudSiNueva(String requestId, int operatorId, int wsId, int durationSeconds) {
        if (requestId == null || requestId.trim().isEmpty() || operatorId < 0 || wsId <= 0 ||
                durationSeconds < 1 || durationSeconds > 86400) {
            return false;
        }
        String sql = "INSERT OR IGNORE INTO SolicitudRiego(request_id,operator_id,ws_id,duration_seconds,status,created_at,updated_at) VALUES(?,?,?,?,?,?,?)";
        String now = Instant.now().toString();
        try (PreparedStatement ps = conexion.prepareStatement(sql)) {
            ps.setString(1, requestId); ps.setInt(2, operatorId); ps.setInt(3, wsId); ps.setInt(4, durationSeconds);
            ps.setString(5, "RECEIVED"); ps.setString(6, now); ps.setString(7, now);
            return ps.executeUpdate() == 1;
        } catch (SQLException e) { System.err.println("Error guardando solicitud: " + e.getMessage()); return false; }
    }

    public synchronized Map<String, Object> obtenerSolicitud(String requestId) {
        try (PreparedStatement ps = conexion.prepareStatement("SELECT * FROM SolicitudRiego WHERE request_id=?")) {
            ps.setString(1, requestId); try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                Map<String,Object> m=new LinkedHashMap<>(); m.put("requestId",rs.getString("request_id"));
                m.put("operatorId",rs.getInt("operator_id")); m.put("wsId",rs.getInt("ws_id"));
                m.put("durationSeconds",rs.getInt("duration_seconds"));
                m.put("status",rs.getString("status"));
                m.put("terminalEvent",rs.getString("terminal_event")); m.put("createdAt",rs.getString("created_at")); return m;
            }
        } catch (SQLException e) { System.err.println("Error consultando solicitud: " + e.getMessage()); return null; }
    }

    public synchronized void actualizarEstadoSolicitud(String requestId, String estado, String terminalEventJson) {
        try (PreparedStatement ps = conexion.prepareStatement("UPDATE SolicitudRiego SET status=?, terminal_event=COALESCE(?,terminal_event), updated_at=? WHERE request_id=?")) {
            ps.setString(1, estado); ps.setString(2, terminalEventJson); ps.setString(3, Instant.now().toString()); ps.setString(4, requestId); ps.executeUpdate();
        } catch (SQLException e) { System.err.println("Error actualizando solicitud: " + e.getMessage()); }
    }

    public synchronized List<Map<String,Object>> listarSolicitudesNoTerminales() {
        List<Map<String,Object>> items = new ArrayList<>();
        String sql = "SELECT request_id,operator_id,ws_id,duration_seconds,status,created_at,updated_at FROM SolicitudRiego " +
                "WHERE UPPER(status) NOT IN ('COMPLETED','REJECTED','FAILED','CANCELLED')";
        try (PreparedStatement ps = conexion.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String,Object> m = new LinkedHashMap<>();
                m.put("requestId", rs.getString("request_id"));
                m.put("operatorId", rs.getInt("operator_id"));
                m.put("wsId", rs.getInt("ws_id"));
                m.put("durationSeconds", rs.getInt("duration_seconds"));
                m.put("status", rs.getString("status"));
                m.put("createdAt", rs.getString("created_at"));
                m.put("updatedAt", rs.getString("updated_at"));
                items.add(m);
            }
        } catch (SQLException e) { System.err.println("Error consultando solicitudes pendientes: " + e.getMessage()); }
        return items;
    }

    public synchronized void marcarEventoTerminalEnviado(String requestId) {
        try (PreparedStatement ps = conexion.prepareStatement("UPDATE SolicitudRiego SET terminal_sent=1, updated_at=? WHERE request_id=?")) {
            ps.setString(1, Instant.now().toString()); ps.setString(2, requestId); ps.executeUpdate();
        } catch (SQLException e) { System.err.println("Error marcando evento terminal enviado: " + e.getMessage()); }
    }

    public synchronized List<Map<String,Object>> listarEventosTerminalesPendientes() {
        List<Map<String,Object>> items = new ArrayList<>();
        try (PreparedStatement ps = conexion.prepareStatement("SELECT request_id,operator_id,terminal_event FROM SolicitudRiego WHERE terminal_event IS NOT NULL AND terminal_sent=0");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                Map<String,Object> m = new LinkedHashMap<>();
                m.put("requestId", rs.getString("request_id"));
                m.put("operatorId", rs.getInt("operator_id"));
                m.put("terminalEvent", rs.getString("terminal_event"));
                items.add(m);
            }
        } catch (SQLException e) { System.err.println("Error listando eventos terminales pendientes: " + e.getMessage()); }
        return items;
    }

    @Override public synchronized void close() {
        try { if (conexion != null && !conexion.isClosed()) conexion.close(); }
        catch (SQLException e) { System.err.println("Error cerrando SQLite: " + e.getMessage()); }
    }
}
