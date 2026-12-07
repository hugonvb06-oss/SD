import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Lógica de CENTRAL (Release 2): sockets cifrados con AES-256-GCM, autenticación con
 * credenciales de WM_Registry, revocación/restauración de claves simétricas, reacción a
 * alertas climáticas de WM_W (vía API_Central / SQLite / Kafka), coordinación de riegos
 * y registro estructurado de auditoría.
 */
public final class CentralService implements AutoCloseable {
    public static final String TOPICO_SOLICITUDES = "wm.riego.solicitudes";
    public static final String TOPICO_RESPUESTAS = "wm.riego.respuestas";
    public static final String TOPICO_LATIDO = "wm.central.latido";
    public static final String TOPICO_ALERTAS = "wm.central.alertas";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> TIPO_MAPA = new TypeReference<Map<String, Object>>() { };
    private static final long TIMEOUT_ACK_INICIO_MS = 15_000;
    private static final long SEGUNDOS_EXTRA_TIMEOUT_SOLICITUD = 45;
    private static final long ANTIGUEDAD_MAXIMA_ESTADO_MS = 3_500;

    private final BaseDatos db;
    private final String servidoresKafka;
    private final KafkaProducer<String, String> productor;
    private final AtomicBoolean ejecutando = new AtomicBoolean(true);
    private final ConcurrentMap<Integer, HiloCentral> sesiones = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, InstantaneaEstacion> ultimosEstados = new ConcurrentHashMap<>();
    private volatile String firmaPanel = "";
    private final ConcurrentMap<Integer, RiegoActivo> activosPorWs = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, RiegoActivo> activosPorSolicitud = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, ControlPendiente> controlesPendientes = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, ConcurrentLinkedQueue<String>> comandosPendientes = new ConcurrentHashMap<>();

    // Estado de seguridad y clima por WS (Release 2).
    private final ConcurrentMap<Integer, Boolean> clavesRevocadas = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, String> alertaClimaActivaPorWs = new ConcurrentHashMap<>();
    private final ConcurrentMap<Integer, Boolean> bloqueoClimaDiferido = new ConcurrentHashMap<>();

    private final ScheduledExecutorService planificador = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "wm-central-supervision"); t.setDaemon(true); return t;
    });
    private final ExecutorService buzonSalida = new ThreadPoolExecutor(2, 2, 0L, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(1000), r -> {
                Thread t = new Thread(r, "wm-central-kafka-buzon"); t.setDaemon(true); return t;
            }, new ThreadPoolExecutor.AbortPolicy());
    private final ConcurrentMap<String, Boolean> eventosTerminalesEnVuelo = new ConcurrentHashMap<>();
    private Thread hiloKafka;

    public CentralService(BaseDatos db, String ipBroker, int puertoBroker) {
        this.db = db;
        this.servidoresKafka = formatearBootstrap(ipBroker, puertoBroker);
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, servidoresKafka);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        p.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "wm-central-productor");
        productor = new KafkaProducer<>(p);
    }

    private static String formatearBootstrap(String anfitrion, int puerto) {
        String h = anfitrion.trim();
        if (h.contains(":") && !h.startsWith("[")) h = "[" + h + "]";
        return h + ":" + puerto;
    }

    public void iniciar() {
        auditar("WM_Central", "local", "ARRANQUE_CENTRAL",
                "Servicio WM_Central iniciado (Kafka=" + servidoresKafka + ").");
        hiloKafka = new Thread(this::bucleConsumoKafka, "wm-central-kafka-consumidor");
        hiloKafka.setDaemon(true);
        hiloKafka.start();
        planificador.scheduleAtFixedRate(this::comprobarTimeouts, 1, 1, TimeUnit.SECONDS);
        planificador.scheduleAtFixedRate(this::sincronizarAlertasClima, 1, 2, TimeUnit.SECONDS);
        planificador.scheduleAtFixedRate(this::reintentarEventosTerminales, 5, 5, TimeUnit.SECONDS);
        planificador.scheduleAtFixedRate(this::reconciliarSolicitudesHuerfanas, 20, 5, TimeUnit.SECONDS);
        planificador.scheduleAtFixedRate(this::publicarLatido, 0, 2, TimeUnit.SECONDS);
    }

    // ------------------------------------------------------------ Auditoría y Seguridad

    public void auditar(String actor, String ipOrigen, String accion, String descripcion) {
        db.registrarAuditoria(actor, ipOrigen, accion, descripcion);
    }

    public List<Map<String, Object>> listarAuditoria(int limite) {
        return db.listarAuditoria(limite);
    }

    public String obtenerCredencialHashRegistry(int idWs) {
        return db.obtenerCredencialHash(idWs);
    }

    public boolean credencialCaducadaRegistry(int idWs) {
        return db.credencialCaducada(idWs);
    }

    public boolean estaClaveRevocada(int idWs) {
        if (Boolean.TRUE.equals(clavesRevocadas.get(idWs))) return true;
        return db.obtenerClaveSimetrica(idWs) == null;
    }

    /**
     * Revoca/restaura las claves simétricas de una WS concreta o de todas (idWs=0).
     * Se borra la clave simétrica de la WS, la estación pasa a FUERA_SERVICIO (Out of Service)
     * y se obliga a WM_WS_M a realizar una nueva autenticación para obtener una nueva clave.
     */
    public boolean restaurarClavesWS(int idWs) {
        if (idWs < 0) {
            System.out.println("El ID de WS debe ser positivo o 0 para todas las WS registradas.");
            return false;
        }
        List<Integer> objetivos = new ArrayList<>();
        if (idWs == 0) {
            for (Map<String, Object> fila : db.listarWS()) {
                int id = entero(fila.get("wsId"), -1);
                if (id > 0) objetivos.add(id);
            }
        } else {
            if (!db.existeWS(idWs)) {
                System.out.println("La WS " + idWs + " no existe en la base de datos.");
                return false;
            }
            objetivos.add(idWs);
        }
        if (objetivos.isEmpty()) {
            System.out.println("No hay estaciones WS registradas para restaurar claves.");
            return false;
        }

        boolean alguna = false;
        for (Integer id : objetivos) {
            clavesRevocadas.put(id, Boolean.TRUE);
            db.revocarClaveSimetrica(id);
            limpiarComandos(id);

            RiegoActivo activo = activosPorWs.get(id);
            if (activo != null) {
                finalizarServicio(activo, "CANCELLED",
                        "Clave simétrica de la WS revocada por WM_Central; estación fuera de servicio.");
            }

            InstantaneaEstacion ant = ultimosEstados.get(id);
            if (ant != null) {
                ultimosEstados.put(id, ant.conEstado("FUERA_SERVICIO"));
            } else {
                ultimosEstados.put(id, new InstantaneaEstacion(id, "FUERA_SERVICIO", 0, 0, 0, null, 0,
                        System.currentTimeMillis()));
            }

            HiloCentral sesion = sesiones.get(id);
            String ip = sesion != null ? sesion.direccionRemota() : "admin-central";
            auditar("ADMIN_CENTRAL", ip, "REVOCACION_CLAVE_WS",
                    "Claves simétricas restauradas/borradas para WS " + id
                            + "; estación pasa a FUERA_SERVICIO hasta nueva autenticación.");
            System.out.println("Clave simétrica de WS " + id
                    + " borrada. La WS queda FUERA_SERVICIO y deberá reautenticarse.");
            alguna = true;
        }
        return alguna;
    }

    /**
     * Permite o deniega el registro de una WS. Además de la lista blanca opcional
     * WM_WS_ALLOWED_IDS, en Release 2 la WS debe haberse dado de alta en WM_Registry.
     */
    public boolean puedeRegistrar(int id) {
        String obliga = System.getenv("WM_WS_REQUIRE_KNOWN");
        if (obliga != null && Boolean.parseBoolean(obliga.trim()) && !db.existeWS(id)) return false;
        String permitidas = System.getenv("WM_WS_ALLOWED_IDS");
        if (permitidas == null || permitidas.trim().isEmpty()) return true;
        for (String token : permitidas.split("[,;\\s]+")) {
            try {
                if (Integer.parseInt(token.trim()) == id) return true;
            } catch (NumberFormatException ignorada) { }
        }
        return false;
    }

    /** Extrae las órdenes pendientes de una WS para adjuntarlas a su próxima respuesta. */
    public List<String> tomarComandos(int idWs) {
        ConcurrentLinkedQueue<String> cola = comandosPendientes.get(idWs);
        List<String> resultado = new ArrayList<>();
        if (cola == null) return resultado;
        String comando;
        while ((comando = cola.poll()) != null) resultado.add(comando);
        return resultado;
    }

    /** Devuelve a la cola las órdenes que no se pudieron entregar (fallo del socket). */
    public void reencolarComandos(int idWs, List<String> comandos) {
        if (comandos == null || comandos.isEmpty()) return;
        ConcurrentLinkedQueue<String> cola = comandosPendientes.computeIfAbsent(idWs, k -> new ConcurrentLinkedQueue<>());
        for (String comando : comandos) cola.offer(comando);
    }

    /** Descarta órdenes obsoletas al conectar/desconectar una WS. */
    public void limpiarComandos(int idWs) {
        ConcurrentLinkedQueue<String> cola = comandosPendientes.get(idWs);
        if (cola != null) cola.clear();
    }

    private void encolarComando(int idWs, String tipo, String idSolicitud, int idOperario, int duracionSegundos) {
        String comando = tipo + "|" + (idSolicitud == null ? "" : idSolicitud) + "|" + idOperario + "|" + duracionSegundos;
        comandosPendientes.computeIfAbsent(idWs, k -> new ConcurrentLinkedQueue<>()).offer(comando);
    }

    /**
     * Autentica la sesión de una WS previamente registrada en WM_Registry, genera su
     * clave simétrica AES-256 única y la persiste en SQLite.
     */
    public String autenticarEstacion(int id, String ubicacion, double caudalLMin, HiloCentral sesion) {
        if (id <= 0 || !Double.isFinite(caudalLMin) || caudalLMin < 0 || ubicacion == null || ubicacion.trim().isEmpty()) {
            return null;
        }
        if (!db.estaRegistradaEnRegistry(id)) {
            return null;
        }
        if (!db.registrarOActualizarWS(id, ubicacion)) return null;

        String nuevaClave = WireProtocol.generarClaveSimetrica();
        if (!db.guardarClaveSimetrica(id, nuevaClave)) return null;
        clavesRevocadas.remove(id);

        limpiarComandos(id);
        HiloCentral anterior = sesiones.put(id, sesion);
        if (anterior != null && anterior != sesion) {
            RiegoActivo interrumpido = activosPorWs.get(id);
            if (interrumpido != null) {
                finalizarServicio(interrumpido, "FAILED",
                        "La conexión del monitor se ha sustituido durante el servicio; resultado no seguro.");
                publicarParadaSeguridad(id, "STOP_IRRIGATION");
            }
            anterior.cerrarDesdeReemplazo();
        }
        ultimosEstados.remove(id);
        db.actualizarEstadoWS(id, "DESCONECTADA");
        System.out.println("WS " + id + " conectada desde " + sesion.direccionRemota()
                + " (" + ubicacion + "); clave simétrica emitida.");

        // Si había sido puesta fuera de servicio por una revocación anterior, al reautenticarse
        // y no tener alerta climática activa se le envía ACTIVATE_WS para restaurarla.
        if (!alertaClimaActivaPorWs.containsKey(id)) {
            encolarComando(id, "ACTIVATE_WS", "AUTH-RESTORE-" + UUID.randomUUID(), 0, 0);
        } else {
            encolarComando(id, "BLOCK_WS", "WEATHER-HOLD-" + UUID.randomUUID(), 0, 0);
        }
        return nuevaClave;
    }

    public void desregistrarEstacion(int id, HiloCentral sesion) {
        boolean eliminada = sesiones.remove(id, sesion);
        if (!eliminada) return;
        limpiarComandos(id);
        boolean revocada = Boolean.TRUE.equals(clavesRevocadas.get(id));
        String nuevoEstado = revocada ? "FUERA_SERVICIO" : "DESCONECTADA";
        db.actualizarEstadoWS(id, nuevoEstado);
        InstantaneaEstacion anterior = ultimosEstados.get(id);
        if (anterior != null) ultimosEstados.put(id, anterior.conEstado(nuevoEstado));
        auditar("WS " + id, sesion.direccionRemota(), "DESCONEXION_WS",
                "Sesión del monitor cerrada; estación marcada como " + nuevoEstado + ".");
        System.err.println("WS " + id + " desconectada; queda marcada " + nuevoEstado + ".");
        RiegoActivo activo = activosPorWs.get(id);
        if (activo != null) {
            finalizarServicio(activo, "FAILED", "La estación se ha desconectado durante el servicio.");
            publicarParadaSeguridad(id, "STOP_IRRIGATION");
        }
    }

    public boolean alRecibirEstado(int idWs, String estadoBruto, double caudalLMin, double litros,
                                   long segundos, String idSolicitud, int idOperario, HiloCentral sesion) {
        if (sesiones.get(idWs) != sesion || sesion == null || !sesion.sesionAbierta()) {
            System.err.println("Se ignora un estado recibido de una sesión WS antigua o cerrada: " + idWs);
            return false;
        }
        String estado = normalizarEstado(estadoBruto);
        if (estado == null || !Double.isFinite(caudalLMin) || caudalLMin < 0 ||
                !Double.isFinite(litros) || litros < 0 || segundos < 0) {
            System.err.println("Estado/telemetría inválidos recibidos de WS " + idWs + "; se ignoran.");
            return false;
        }
        InstantaneaEstacion anterior = ultimosEstados.get(idWs);
        double volumen = Math.max(0, litros);
        if (anterior != null && anterior.litros > volumen) volumen = anterior.litros;
        InstantaneaEstacion instantanea = new InstantaneaEstacion(idWs, estado, caudalLMin, volumen,
                segundos, vacioANulo(idSolicitud), idOperario, System.currentTimeMillis());
        ultimosEstados.put(idWs, instantanea);
        db.actualizarEstadoWS(idWs, estado);
        db.actualizarAguaWS(idWs, volumen);

        if (anterior == null || !anterior.estado.equals(estado)) {
            auditar("WS " + idWs, sesion.direccionRemota(),
                    "FUGA".equals(estado) ? "INCIDENCIA_FUGA" : "CAMBIO_ESTADO_WS",
                    "WS " + idWs + " cambia a estado " + estado + " (agua=" + fmt(volumen) + " L).");
        }

        ControlPendiente pendiente = controlesPendientes.get(idWs);
        if (pendiente != null && pendiente.estadoEsperado.equals(estado)) {
            controlesPendientes.remove(idWs, pendiente);
            System.out.println("WS " + idWs + ": orden " + pendiente.tipoComando + " confirmada por estado " + estado + ".");
        }
        System.out.printf(Locale.ROOT,
                "[WS %d] Estado=%s | Caudal=%.2f L/min | Volumen=%.2f L | Tiempo=%d s%n",
                idWs, estado, caudalLMin, volumen, segundos);

        RiegoActivo activo = activosPorWs.get(idWs);
        if (activo == null && instantanea.idSolicitud != null) {
            activo = recuperarActivo(instantanea);
        }
        if (activo != null) {
            synchronized (activo) {
                boolean mismoSolicitud = instantanea.idSolicitud != null
                        && activo.idSolicitud.equals(instantanea.idSolicitud) && activo.idOperario == idOperario;
                boolean finSinSolicitud = instantanea.idSolicitud == null && activo.iniciado;
                if (!activo.terminal.get() && (mismoSolicitud || finSinSolicitud)) {
                    activo.ultimoCaudal = caudalLMin;
                    activo.ultimoVolumen = volumen;
                    activo.ultimoTiempo = segundos;
                    if ("REGANDO".equals(estado)) {
                        if (!activo.iniciado) {
                            activo.iniciado = true;
                            activo.iniciadoEnMillis = System.currentTimeMillis() - segundos * 1000L;
                            db.actualizarEstadoSolicitud(activo.idSolicitud, "STARTED", null);
                            publicarEvento(activo, "STARTED", "La WS ha confirmado que el riego está en curso.", false);
                            auditar("WS " + idWs, sesion.direccionRemota(), "RIEGO_INICIADO",
                                    "Solicitud " + activo.idSolicitud + " en curso (operario=" + activo.idOperario + ").");
                        }
                        publicarEvento(activo, "PROGRESS", "Riego en curso.", false);
                    } else if (activo.iniciado && "ACTIVADA".equals(estado)) {
                        finalizarServicio(activo, "COMPLETED", "Riego finalizado.");
                        auditar("WS " + idWs, sesion.direccionRemota(), "RIEGO_COMPLETADO",
                                "Solicitud " + activo.idSolicitud + " completada con normalidad.");
                    } else if (!activo.iniciado && "ACTIVADA".equals(estado) && segundos > 0) {
                        finalizarServicio(activo, "COMPLETED", "Riego finalizado; la transición intermedia no se observó.");
                    }
                }
            }
        }

        if ("FUGA".equals(estado)) {
            RiegoActivo enCurso = activosPorWs.get(idWs);
            if (enCurso != null) {
                finalizarServicio(enCurso, "FAILED", "La estación ha notificado una avería/fuga; el riego finaliza de inmediato.");
            }
        } else if ("DESCONECTADA".equals(estado)) {
            RiegoActivo enCurso = activosPorWs.get(idWs);
            if (enCurso != null) {
                finalizarServicio(enCurso, "FAILED", "La estación se ha desconectado durante el servicio.");
            }
        } else if ("FUERA_SERVICIO".equals(estado)) {
            RiegoActivo enCurso = activosPorWs.get(idWs);
            if (enCurso != null) finalizarServicio(enCurso, "CANCELLED", "La estación ha sido bloqueada.");
        }

        // Si había una alerta climática esperando a que el riego en curso terminase con
        // normalidad, en cuanto la WS deja de regar se envía BLOCK_WS para pasarla a Out of Service.
        if (!"REGANDO".equals(estado) && activosPorWs.get(idWs) == null
                && Boolean.TRUE.equals(bloqueoClimaDiferido.remove(idWs))
                && alertaClimaActivaPorWs.containsKey(idWs)) {
            controlesPendientes.put(idWs, new ControlPendiente("BLOCK_WS", "FUERA_SERVICIO"));
            encolarComando(idWs, "BLOCK_WS", "CLIMA-" + UUID.randomUUID(), 0, 0);
            auditar("WM_W", "API_Central", "BLOQUEO_CLIMA_POST_RIEGO",
                    "Riego finalizado con normalidad en WS " + idWs + "; se pasa a FUERA_SERVICIO por alerta climática.");
        }
        return true;
    }

    // ------------------------------------------------------------ Clima (WM_W -> API_Central -> Central)

    /**
     * Procesa una notificación climática (recibida por Kafka o sincronizada desde la
     * tabla AlertaClima de SQLite escrita por API_Central).
     *
     * Según el enunciado:
     *  - Si hay alerta (< 0 ºC o lluvia): si se está realizando un riego, este finaliza
     *    con normalidad y posteriormente la WS pasa a "fuera de servicio". Si no está
     *    regando, pasa de inmediato a "fuera de servicio".
     *  - Cuando el clima vuelve a ser favorable: se cancela la alerta y la WS se restaura.
     */
    public void aplicarAlertaCiudad(String ciudad, boolean alerta, String motivo, double temperatura, boolean lluvia) {
        if (ciudad == null || ciudad.trim().isEmpty()) return;
        List<Map<String, Object>> estaciones = db.listarWS();
        for (Map<String, Object> fila : estaciones) {
            int idWs = entero(fila.get("wsId"), -1);
            String ubicacion = texto(fila.get("location"));
            if (idWs <= 0 || !coincideCiudad(ubicacion, ciudad)) continue;

            boolean teniaAlerta = alertaClimaActivaPorWs.containsKey(idWs);
            if (alerta) {
                String descripcionMotivo = describirMotivoClima(motivo, temperatura, lluvia);
                alertaClimaActivaPorWs.put(idWs, descripcionMotivo);
                db.actualizarEstadoAlertaClimaWS(idWs, true, descripcionMotivo);
                if (!teniaAlerta) {
                    auditar("WM_W", "API_Central", "ALERTA_CLIMATICA_ACTIVA",
                            "Alerta climática en '" + ciudad + "' afecta a WS " + idWs + " (" + ubicacion + "): " + descripcionMotivo);
                    HiloCentral sesion = sesiones.get(idWs);
                    InstantaneaEstacion snap = ultimosEstados.get(idWs);
                    boolean regando = activosPorWs.containsKey(idWs)
                            || (snap != null && "REGANDO".equals(snap.estado));
                    if (regando) {
                        bloqueoClimaDiferido.put(idWs, Boolean.TRUE);
                        System.out.println("[CLIMA] Alerta en WS " + idWs + " (" + descripcionMotivo
                                + "): el riego en curso finalizará con normalidad y después pasará a Out of Service.");
                    } else if (sesion != null && sesion.sesionAbierta()) {
                        controlesPendientes.put(idWs, new ControlPendiente("BLOCK_WS", "FUERA_SERVICIO"));
                        encolarComando(idWs, "BLOCK_WS", "CLIMA-" + UUID.randomUUID(), 0, 0);
                        System.out.println("[CLIMA] Alerta en WS " + idWs + " (" + descripcionMotivo
                                + "): orden BLOCK_WS encolada.");
                    } else {
                        db.actualizarEstadoWS(idWs, "FUERA_SERVICIO");
                    }
                }
            } else {
                bloqueoClimaDiferido.remove(idWs);
                String previo = alertaClimaActivaPorWs.remove(idWs);
                db.actualizarEstadoAlertaClimaWS(idWs, false, null);
                if (previo != null) {
                    auditar("WM_W", "API_Central", "ALERTA_CLIMATICA_CANCELADA",
                            "Clima favorable en '" + ciudad + "'; se restaura WS " + idWs + " (" + ubicacion + ").");
                    if (!estaClaveRevocada(idWs)) {
                        HiloCentral sesion = sesiones.get(idWs);
                        if (sesion != null && sesion.sesionAbierta()) {
                            controlesPendientes.put(idWs, new ControlPendiente("ACTIVATE_WS", "ACTIVADA"));
                            encolarComando(idWs, "ACTIVATE_WS", "CLIMA-RESTORE-" + UUID.randomUUID(), 0, 0);
                            System.out.println("[CLIMA] Alerta cancelada para WS " + idWs + ": orden ACTIVATE_WS encolada.");
                        }
                    }
                }
            }
        }
    }

    private void sincronizarAlertasClima() {
        try {
            List<Map<String, Object>> alertas = db.listarAlertasClima();
            Set<Integer> wsConAlerta = new HashSet<>();
            List<Map<String, Object>> estaciones = db.listarWS();

            for (Map<String, Object> filaAlerta : alertas) {
                String ciudad = texto(filaAlerta.get("ciudad"));
                boolean activa = Boolean.TRUE.equals(filaAlerta.get("alerta"));
                String motivo = texto(filaAlerta.get("motivo"));
                double temp = numero(filaAlerta.get("temperatura"), 0.0);
                boolean lluvia = Boolean.TRUE.equals(filaAlerta.get("lluvia"));
                aplicarAlertaCiudad(ciudad, activa, motivo, temp, lluvia);
                if (activa) {
                    for (Map<String, Object> ws : estaciones) {
                        int id = entero(ws.get("wsId"), -1);
                        if (id > 0 && coincideCiudad(texto(ws.get("location")), ciudad)) {
                            wsConAlerta.add(id);
                        }
                    }
                }
            }

            // Si se eliminó una ciudad con alerta, restauramos las WS que ya no estén afectadas.
            for (Integer idWs : new ArrayList<>(alertaClimaActivaPorWs.keySet())) {
                if (!wsConAlerta.contains(idWs)) {
                    alertaClimaActivaPorWs.remove(idWs);
                    bloqueoClimaDiferido.remove(idWs);
                    db.actualizarEstadoAlertaClimaWS(idWs, false, null);
                    if (!estaClaveRevocada(idWs)) {
                        HiloCentral sesion = sesiones.get(idWs);
                        if (sesion != null && sesion.sesionAbierta()) {
                            controlesPendientes.put(idWs, new ControlPendiente("ACTIVATE_WS", "ACTIVADA"));
                            encolarComando(idWs, "ACTIVATE_WS", "CLIMA-RESTORE-" + UUID.randomUUID(), 0, 0);
                        }
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("Error sincronizando alertas climáticas: " + e.getMessage());
        }
    }

    private static boolean coincideCiudad(String ubicacionWs, String ciudadAlerta) {
        if (ubicacionWs == null || ciudadAlerta == null) return false;
        String u = normalizarTextoCiudad(ubicacionWs);
        String c = normalizarTextoCiudad(ciudadAlerta);
        if (u.isEmpty() || c.isEmpty()) return false;
        if (u.equals(c) || u.contains(c) || c.contains(u)) return true;
        String baseC = c.split("[,;-]")[0].trim();
        String baseU = u.split("[,;-]")[0].trim();
        return (!baseC.isEmpty() && u.contains(baseC)) || (!baseU.isEmpty() && c.contains(baseU));
    }

    private static String normalizarTextoCiudad(String s) {
        return s.trim().toLowerCase(Locale.ROOT)
                .replace('á', 'a').replace('é', 'e').replace('í', 'i')
                .replace('ó', 'o').replace('ú', 'u');
    }

    private static String describirMotivoClima(String motivo, double temp, boolean lluvia) {
        StringBuilder sb = new StringBuilder();
        if (motivo != null && !motivo.trim().isEmpty() && !"NONE".equalsIgnoreCase(motivo.trim())) {
            sb.append(motivo.trim());
        } else if (lluvia && temp < 0) {
            sb.append("Helada y lluvia");
        } else if (temp < 0) {
            sb.append("Temperatura bajo 0 °C");
        } else if (lluvia) {
            sb.append("Lluvia detectada");
        } else {
            sb.append("Alerta meteorológica");
        }
        if (Double.isFinite(temp)) {
            double celsius = temp > 150.0 ? temp - 273.15 : temp;
            sb.append(String.format(Locale.ROOT, " (%.1f °C)", celsius));
        }
        return sb.toString();
    }

    private RiegoActivo recuperarActivo(InstantaneaEstacion instantanea) {
        Map<String, Object> fila = db.obtenerSolicitud(instantanea.idSolicitud);
        if (fila == null || esTerminal(texto(fila.get("status")))) return null;
        int idOperario = entero(fila.get("operatorId"), instantanea.idOperario);
        int idWs = entero(fila.get("wsId"), instantanea.idWs);
        int duracion = entero(fila.get("durationSeconds"), 0);
        if (duracion <= 0) return null;
        RiegoActivo recuperado = new RiegoActivo(instantanea.idSolicitud, idOperario, idWs, duracion);
        recuperado.iniciado = true;
        recuperado.iniciadoEnMillis = System.currentTimeMillis() - instantanea.segundos * 1000L;
        recuperado.ultimoCaudal = instantanea.caudalLMin;
        recuperado.ultimoVolumen = instantanea.litros;
        recuperado.ultimoTiempo = instantanea.segundos;
        recuperado.volumenBase = 0;
        RiegoActivo ganador = activosPorWs.putIfAbsent(idWs, recuperado);
        if (ganador != null) return ganador;
        activosPorSolicitud.put(instantanea.idSolicitud, recuperado);
        db.actualizarEstadoSolicitud(instantanea.idSolicitud, "STARTED", null);
        System.out.println("Seguimiento de solicitud " + instantanea.idSolicitud + " recuperado tras reconexión.");
        return recuperado;
    }

    private static String normalizarEstado(String estado) {
        if (estado == null) return null;
        String s = estado.trim().toUpperCase(Locale.ROOT).replace(' ', '_').replace('-', '_');
        switch (s) {
            case "ACTIVADA": case "ACTIVA": case "IDLE": case "AVAILABLE": case "READY": case "VERDE":
                return "ACTIVADA";
            case "REGANDO": case "WATERING": case "RIEGO_ACTIVO": case "RIEGO":
                return "REGANDO";
            case "FUGA": case "FAULT": case "KO": case "AVERIA": case "AVERIA_DETECTADA": case "ROJO":
                return "FUGA";
            case "FUERA_SERVICIO": case "FUERA_DE_SERVICIO": case "OUT_OF_SERVICE": case "BLOQUEADA": case "BLOCKED": case "PARADA": case "NARANJA":
                return "FUERA_SERVICIO";
            case "DESCONECTADA": case "DISCONNECTED": case "GRIS":
                return "DESCONECTADA";
            default: return null;
        }
    }

    private void bucleConsumoKafka() {
        while (ejecutando.get()) {
            try {
                if (gestionTopicsHabilitada()) asegurarTopics();
                Properties p = new Properties();
                p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, servidoresKafka);
                p.put(ConsumerConfig.GROUP_ID_CONFIG, "wm-central-solicitudes-v1");
                p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
                p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
                p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
                p.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000");
                p.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "3000");
                try (KafkaConsumer<String, String> consumidor = new KafkaConsumer<>(p)) {
                    consumidor.subscribe(Arrays.asList(TOPICO_SOLICITUDES, TOPICO_ALERTAS));
                    System.out.println("CENTRAL escuchando Kafka en " + TOPICO_SOLICITUDES + " y " + TOPICO_ALERTAS);
                    while (ejecutando.get()) {
                        ConsumerRecords<String, String> registros = consumidor.poll(Duration.ofMillis(500));
                        for (ConsumerRecord<String, String> registro : registros) {
                            final Map<String, Object> mensaje;
                            try {
                                mensaje = JSON.readValue(registro.value(), TIPO_MAPA);
                            } catch (Exception malFormada) {
                                System.err.println("Mensaje Kafka mal formado (se descarta): " + malFormada.getMessage());
                                continue;
                            }
                            if (TOPICO_ALERTAS.equals(registro.topic())) {
                                manejarMensajeAlertaKafka(mensaje);
                            } else {
                                manejarSolicitud(mensaje);
                            }
                        }
                        if (!registros.isEmpty()) consumidor.commitSync(Duration.ofSeconds(10));
                    }
                }
            } catch (Exception e) {
                if (ejecutando.get()) {
                    System.err.println("Kafka de CENTRAL no disponible: " + e.getMessage() + ". Se reintentará en 2 s.");
                    dormir(2000);
                }
            }
        }
    }

    private void manejarMensajeAlertaKafka(Map<String, Object> msg) {
        String tipo = texto(msg.get("type"));
        String ciudad = texto(msg.get("ciudad"));
        boolean alerta = "ALERTA_CLIMA".equalsIgnoreCase(tipo) || Boolean.TRUE.equals(msg.get("alerta"));
        String motivo = texto(msg.get("motivo"));
        double temp = numero(msg.get("temperatura"), 0.0);
        boolean lluvia = Boolean.TRUE.equals(msg.get("lluvia"));
        aplicarAlertaCiudad(ciudad, alerta, motivo, temp, lluvia);
    }

    private boolean gestionTopicsHabilitada() {
        String configurado = System.getenv("WM_CENTRAL_MANAGE_TOPICS");
        return configurado == null || Boolean.parseBoolean(configurado.trim());
    }

    private void asegurarTopics() throws Exception {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, servidoresKafka);
        p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000");
        try (AdminClient admin = AdminClient.create(p)) {
            Set<String> existentes = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            List<NewTopic> faltantes = new ArrayList<>();
            for (String tema : Arrays.asList(TOPICO_SOLICITUDES, TOPICO_RESPUESTAS, TOPICO_LATIDO, TOPICO_ALERTAS)) {
                if (!existentes.contains(tema)) faltantes.add(new NewTopic(tema, 3, (short) 1));
            }
            if (!faltantes.isEmpty()) {
                try { admin.createTopics(faltantes).all().get(15, TimeUnit.SECONDS); }
                catch (ExecutionException e) {
                    if (!(causaRaiz(e) instanceof TopicExistsException)) throw e;
                }
            }
        }
    }

    private void manejarSolicitud(Map<String, Object> solicitud) throws Exception {
        String tipo = texto(solicitud.get("type"));
        String idSolicitud = texto(solicitud.get("requestId"));
        if (idSolicitud == null || idSolicitud.trim().isEmpty()) {
            System.err.println("Petición Kafka ignorada: falta requestId.");
            return;
        }

        int idOperario = entero(solicitud.get("operatorId"), -1);
        String ipOperario = texto(solicitud.get("clientIp"));
        if (ipOperario == null || ipOperario.isEmpty()) ipOperario = "kafka-fo-" + idOperario;
        if (idOperario <= 0) {
            System.err.println("Petición " + idSolicitud + " ignorada: operatorId inválido.");
            return;
        }

        if ("LIST_AVAILABLE_WS".equals(tipo)) {
            if (!db.existeOperario(idOperario)) {
                auditar("FO " + idOperario, ipOperario, "CONSULTA_WS_DENEGADA",
                        "Operario " + idOperario + " no registrado en CENTRAL.");
                publicarEventoGenerico(idSolicitud, idOperario, -1, "REJECTED",
                        "El operario no está registrado en CENTRAL.");
                return;
            }
            Map<String, Object> respuesta = new LinkedHashMap<>();
            respuesta.put("type", "AVAILABLE_WS_LIST");
            respuesta.put("requestId", idSolicitud);
            respuesta.put("operatorId", idOperario);
            respuesta.put("stations", listarWsDisponiblesEnLinea());
            respuesta.put("createdAt", Instant.now().toString());
            publicarAsincrono(TOPICO_RESPUESTAS, Integer.toString(idOperario), respuesta);
            return;
        }

        if ("CONSULTAR_ESTADO".equals(tipo)) {
            if (!db.existeOperario(idOperario)) {
                publicarEventoGenerico(idSolicitud, idOperario, -1, "REJECTED",
                        "El operario no está registrado en CENTRAL.");
                return;
            }
            Map<String, Object> fila = db.obtenerSolicitud(idSolicitud);
            if (fila == null) {
                publicarEventoGenerico(idSolicitud, idOperario, -1, "REJECTED",
                        "No existe ninguna solicitud con ese requestId.");
                return;
            }
            int propietario = entero(fila.get("operatorId"), -1);
            int idWs = entero(fila.get("wsId"), -1);
            if (propietario != idOperario) {
                publicarEventoGenerico(idSolicitud, idOperario, idWs, "REJECTED",
                        "La solicitud no pertenece a este operario.");
                return;
            }
            String eventoTerminal = texto(fila.get("terminalEvent"));
            if (eventoTerminal != null && !eventoTerminal.isEmpty()) {
                publicarDirecto(TOPICO_RESPUESTAS, Integer.toString(idOperario), eventoTerminal);
                return;
            }
            RiegoActivo activo = activosPorSolicitud.get(idSolicitud);
            if (activo != null) {
                publicarEvento(activo, "PROGRESS", "El servicio sigue en curso.", false);
                return;
            }
            String estadoActual = texto(fila.get("status"));
            Map<String, Object> evento = crearEvento(idSolicitud, idOperario, idWs,
                    estadoActual == null ? "RECEIVED" : estadoActual,
                    "Estado actual de la solicitud.", 0, 0, 0);
            publicarAsincrono(TOPICO_RESPUESTAS, Integer.toString(idOperario), evento);
            return;
        }

        if (!"RIEGO_REQUEST".equals(tipo)) {
            publicarEventoGenerico(idSolicitud, idOperario, entero(solicitud.get("wsId"), -1),
                    "REJECTED", "Tipo de solicitud desconocido.");
            return;
        }

        int idWs = entero(solicitud.get("wsId"), -1);
        int duracion = entero(solicitud.get("durationSeconds"), -1);
        if (idWs <= 0 || duracion < 1 || duracion > 86400) {
            publicarEventoGenerico(idSolicitud, idOperario, idWs, "REJECTED",
                    "ID de WS o duración inválidos. La duración debe estar entre 1 y 86400 segundos.");
            return;
        }

        boolean nueva = db.guardarSolicitudSiNueva(idSolicitud, idOperario, idWs, duracion);
        if (!nueva) {
            Map<String, Object> anterior = db.obtenerSolicitud(idSolicitud);
            if (anterior == null) {
                publicarEventoGenerico(idSolicitud, idOperario, idWs, "FAILED",
                        "CENTRAL no pudo persistir la solicitud; no se ha enviado una orden de riego.");
                return;
            }

            int operarioAntiguo = entero(anterior.get("operatorId"), -1);
            int wsAntigua = entero(anterior.get("wsId"), -1);
            int duracionAntigua = entero(anterior.get("durationSeconds"), -1);
            if (operarioAntiguo != idOperario || wsAntigua != idWs || duracionAntigua != duracion) {
                Map<String, Object> conflicto = crearEvento(idSolicitud, idOperario, idWs, "REJECTED",
                        "El requestId ya se utilizó con parámetros diferentes; no se repetirá el riego.", 0, 0, 0);
                publicarAsincrono(TOPICO_RESPUESTAS, Integer.toString(idOperario), conflicto);
                return;
            }

            String terminal = texto(anterior.get("terminalEvent"));
            if (terminal != null && !terminal.isEmpty()) {
                if (publicarDirecto(TOPICO_RESPUESTAS, Integer.toString(idOperario), terminal)) {
                    db.marcarEventoTerminalEnviado(idSolicitud);
                }
                return;
            }

            RiegoActivo activoExistente = activosPorSolicitud.get(idSolicitud);
            if (activoExistente != null) {
                publicarEvento(activoExistente, activoExistente.iniciado ? "PROGRESS" : "RECEIVED",
                        "Solicitud repetida detectada; no se vuelve a activar la estación.", false);
                return;
            }

            InstantaneaEstacion actual = ultimosEstados.get(idWs);
            if (actual != null && idSolicitud.equals(actual.idSolicitud)) {
                RiegoActivo recuperado = recuperarActivo(actual);
                if (recuperado != null) {
                    publicarEvento(recuperado, recuperado.iniciado ? "PROGRESS" : "RECEIVED",
                            "Seguimiento recuperado; no se reenviará la orden de inicio.", false);
                    return;
                }
            }

            publicarEventoGenerico(idSolicitud, idOperario, idWs, "RECEIVED",
                    "Solicitud duplicada; CENTRAL está recuperando el estado y no repetirá el riego.");
            return;
        }

        if (!marcaTiempoFresca(solicitud.get("createdAt"))) {
            auditar("FO " + idOperario, ipOperario, "RIEGO_RECHAZADO",
                    "Solicitud " + idSolicitud + " rechazada por timestamp antiguo o inválido.");
            rechazar(idSolicitud, idOperario, idWs,
                    "La solicitud es demasiado antigua o no contiene una fecha createdAt válida; no se iniciará un riego atrasado.");
            return;
        }

        if (!db.existeOperario(idOperario)) {
            auditar("FO " + idOperario, ipOperario, "RIEGO_RECHAZADO",
                    "Operario " + idOperario + " no registrado en CENTRAL.");
            rechazar(idSolicitud, idOperario, idWs,
                    "El operario no está registrado en CENTRAL.");
            return;
        }

        publishGenericAndCheck(idSolicitud, idOperario, idWs);

        if (!db.existeWS(idWs) || !db.estaRegistradaEnRegistry(idWs)) {
            auditar("FO " + idOperario, ipOperario, "RIEGO_RECHAZADO",
                    "WS " + idWs + " no está dada de alta en WM_Registry.");
            rechazar(idSolicitud, idOperario, idWs, "La WS no está dada de alta en WM_Registry.");
            return;
        }

        if (estaClaveRevocada(idWs)) {
            auditar("FO " + idOperario, ipOperario, "RIEGO_RECHAZADO",
                    "WS " + idWs + " tiene la clave simétrica revocada (requiere reautenticación).");
            rechazar(idSolicitud, idOperario, idWs,
                    "La WS tiene su clave simétrica revocada y está fuera de servicio hasta reautenticarse.");
            return;
        }

        String motivoClima = alertaClimaActivaPorWs.get(idWs);
        if (motivoClima != null) {
            auditar("FO " + idOperario, ipOperario, "RIEGO_RECHAZADO_CLIMA",
                    "WS " + idWs + " con alerta climática activa (" + motivoClima + ").");
            rechazar(idSolicitud, idOperario, idWs,
                    "Riego suspendido por alerta climática de WM_W: " + motivoClima);
            return;
        }

        HiloCentral sesion = sesiones.get(idWs);
        Map<String, Object> ws = db.obtenerWS(idWs);
        String estado = ws == null ? null : texto(ws.get("state"));
        InstantaneaEstacion estadoActual = ultimosEstados.get(idWs);
        ControlPendiente controlPendiente = controlesPendientes.get(idWs);
        if (controlPendiente != null) {
            rechazar(idSolicitud, idOperario, idWs,
                    "La WS tiene una orden administrativa pendiente de confirmación: " + controlPendiente.tipoComando + ".");
            return;
        }
        if (sesion == null || !sesion.sesionAbierta() || !estadoReciente(idWs) || estadoActual == null) {
            auditar("FO " + idOperario, ipOperario, "RIEGO_RECHAZADO",
                    "WS " + idWs + " desconectada al solicitar riego " + idSolicitud + ".");
            rechazar(idSolicitud, idOperario, idWs,
                    "La WS está desconectada o no responde a las comprobaciones periódicas.");
            return;
        }
        if (!"ACTIVADA".equalsIgnoreCase(estado) || !"ACTIVADA".equals(estadoActual.estado)) {
            auditar("FO " + idOperario, ipOperario, "RIEGO_RECHAZADO",
                    "WS " + idWs + " no disponible (estado=" + estado + ").");
            rechazar(idSolicitud, idOperario, idWs,
                    "La WS no está disponible. Estado actual: " + estado);
            return;
        }

        RiegoActivo activo = new RiegoActivo(idSolicitud, idOperario, idWs, duracion);
        activo.volumenBase = estadoActual.litros;
        RiegoActivo previo = activosPorWs.putIfAbsent(idWs, activo);
        if (previo != null) {
            finalizarServicio(activo, "REJECTED", "La WS ya tiene un servicio en curso.");
            return;
        }
        activosPorSolicitud.put(idSolicitud, activo);
        db.actualizarEstadoSolicitud(idSolicitud, "AUTHORIZED", null);
        publicarEvento(activo, "AUTHORIZED", "La WS está disponible; se solicita el inicio del riego.", false);

        encolarComando(idWs, "START_IRRIGATION", idSolicitud, idOperario, duracion);
        activo.comandoEnviado = true;
        activo.comandoEnviadoEnMillis = System.currentTimeMillis();
        auditar("FO " + idOperario, ipOperario, "RIEGO_AUTORIZADO",
                "Solicitud " + idSolicitud + " autorizada para WS " + idWs + " (" + duracion + " s).");
        System.out.println("Orden de riego encolada para la WS " + idWs + ": requestId=" + idSolicitud);
    }

    private void publishGenericAndCheck(String idSolicitud, int idOperario, int idWs) {
        publicarEventoGenerico(idSolicitud, idOperario, idWs, "RECEIVED", "Solicitud recibida por CENTRAL.");
        db.actualizarEstadoSolicitud(idSolicitud, "CHECKING", null);
        publicarEventoGenerico(idSolicitud, idOperario, idWs, "CHECKING",
                "Comprobando operario, estación, credenciales y disponibilidad.");
    }

    private void rechazar(String idSolicitud, int idOperario, int idWs, String mensaje) {
        Map<String, Object> evento = crearEvento(idSolicitud, idOperario, idWs, "REJECTED", mensaje, 0, 0, 0);
        enviarTerminal(evento);
    }

    private void publicarEventoGenerico(String idSolicitud, int idOperario, int idWs, String estado, String mensaje) {
        Map<String, Object> evento = crearEvento(idSolicitud, idOperario, idWs, estado, mensaje, 0, 0, 0);
        publicarAsincrono(TOPICO_RESPUESTAS, Integer.toString(idOperario), evento);
    }

    private void publicarEvento(RiegoActivo activo, String estado, String mensaje, boolean terminal) {
        synchronized (activo) {
            if (!terminal && activo.terminal.get()) return;
            Map<String, Object> evento = crearEvento(activo.idSolicitud, activo.idOperario, activo.idWs,
                    estado, mensaje, activo.ultimoCaudal, activo.ultimoVolumen, activo.ultimoTiempo);
            evento.put("serviceVolumeLitres", Math.max(0.0, activo.ultimoVolumen - activo.volumenBase));
            if (terminal) enviarTerminal(evento);
            else {
                db.actualizarEstadoSolicitud(activo.idSolicitud, estado, null);
                publicarAsincrono(TOPICO_RESPUESTAS, Integer.toString(activo.idOperario), evento);
            }
        }
    }

    private Map<String, Object> crearEvento(String idSolicitud, int idOperario, int idWs, String estado,
                                            String mensaje, double caudal, double volumen, long transcurrido) {
        Map<String, Object> evento = new LinkedHashMap<>();
        evento.put("type", "RIEGO_EVENT"); evento.put("requestId", idSolicitud);
        evento.put("operatorId", idOperario); evento.put("wsId", idWs); evento.put("status", estado);
        evento.put("message", mensaje); evento.put("flowLMin", caudal); evento.put("volumeLitres", volumen);
        evento.put("elapsedSeconds", transcurrido); evento.put("createdAt", Instant.now().toString()); return evento;
    }

    private void enviarTerminal(Map<String, Object> evento) {
        String idSolicitud = texto(evento.get("requestId"));
        String estado = texto(evento.get("status"));
        String textoJson;
        try { textoJson = JSON.writeValueAsString(evento); }
        catch (Exception e) { System.err.println("No se pudo serializar el evento terminal: " + e.getMessage()); return; }
        db.actualizarEstadoSolicitud(idSolicitud, estado, textoJson);
        encolarEventoTerminal(idSolicitud, String.valueOf(evento.get("operatorId")), textoJson);
    }

    private boolean publicarAsincrono(String tema, String clave, Map<String, Object> mensaje) {
        try {
            String textoJson = JSON.writeValueAsString(mensaje);
            productor.send(new ProducerRecord<>(tema, clave, textoJson), (metadatos, excepcion) -> {
                if (excepcion != null) System.err.println("Error publicando mensaje asíncrono en " + tema + ": " + excepcion.getMessage());
            });
            return true;
        } catch (Exception e) {
            System.err.println("No se pudo encolar mensaje Kafka en " + tema + ": " + e.getMessage());
            return false;
        }
    }

    private void encolarEventoTerminal(String idSolicitud, String clave, String textoJson) {
        if (idSolicitud == null || textoJson == null || eventosTerminalesEnVuelo.putIfAbsent(idSolicitud, Boolean.TRUE) != null) return;
        try {
            buzonSalida.execute(() -> {
                try {
                    if (publicarDirecto(TOPICO_RESPUESTAS, clave, textoJson)) db.marcarEventoTerminalEnviado(idSolicitud);
                } finally {
                    eventosTerminalesEnVuelo.remove(idSolicitud);
                }
            });
        } catch (RejectedExecutionException e) {
            eventosTerminalesEnVuelo.remove(idSolicitud);
            System.err.println("Buzón de CENTRAL cerrado; el evento queda pendiente en SQLite para el siguiente arranque.");
        }
    }

    private boolean publicarDirecto(String tema, String clave, String textoJson) {
        try {
            productor.send(new ProducerRecord<>(tema, clave, textoJson)).get(35, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            System.err.println("No se pudo publicar en " + tema + ": " + e.getMessage()); return false;
        }
    }

    private void finalizarServicio(RiegoActivo activo, String estado, String mensaje) {
        if (activo == null) return;
        synchronized (activo) {
            if (!activo.terminal.compareAndSet(false, true)) return;
            activosPorWs.remove(activo.idWs, activo);
            activosPorSolicitud.remove(activo.idSolicitud, activo);
            publicarEvento(activo, estado, mensaje, true);
            System.out.println("Servicio " + activo.idSolicitud + " finalizado con estado " + estado + ".");
        }
    }

    private void comprobarTimeouts() {
        try {
            long ahora = System.currentTimeMillis();
            for (Map.Entry<Integer, ControlPendiente> entrada : controlesPendientes.entrySet()) {
                ControlPendiente pendiente = entrada.getValue();
                if (pendiente != null && ahora - pendiente.creadoEnMillis > 15_000L) {
                    if (controlesPendientes.remove(entrada.getKey(), pendiente)) {
                        System.out.println("WS " + entrada.getKey() + ": la orden " + pendiente.tipoComando
                                + " no se confirmó en 15 s; se libera el bloqueo de nuevas solicitudes.");
                    }
                }
            }
            for (RiegoActivo activo : activosPorSolicitud.values()) {
                if (activo.comandoEnviado && !activo.iniciado && ahora - activo.comandoEnviadoEnMillis > TIMEOUT_ACK_INICIO_MS) {
                    finalizarServicio(activo, "FAILED", "La WS no confirmó el inicio dentro del tiempo esperado.");
                    publicarParadaSeguridad(activo.idWs, "STOP_IRRIGATION");
                } else if (activo.iniciado && ahora - activo.iniciadoEnMillis > (activo.duracionSegundos + SEGUNDOS_EXTRA_TIMEOUT_SOLICITUD) * 1000L) {
                    finalizarServicio(activo, "FAILED", "Se agotó el tiempo máximo de supervisión del riego.");
                    publicarParadaSeguridad(activo.idWs, "STOP_IRRIGATION");
                }
            }
        } catch (Exception e) { System.err.println("Error supervisando timeouts: " + e.getMessage()); }
    }

    private void reintentarEventosTerminales() {
        try {
            for (Map<String, Object> fila : db.listarEventosTerminalesPendientes()) {
                String idSolicitud = texto(fila.get("requestId"));
                String textoJson = texto(fila.get("terminalEvent"));
                if (textoJson != null) encolarEventoTerminal(idSolicitud, String.valueOf(fila.get("operatorId")), textoJson);
            }
        } catch (Exception e) { System.err.println("Error reintentando notificaciones terminales: " + e.getMessage()); }
    }

    private void reconciliarSolicitudesHuerfanas() {
        try {
            long ahora = System.currentTimeMillis();
            for (Map<String, Object> fila : db.listarSolicitudesNoTerminales()) {
                String idSolicitud = texto(fila.get("requestId"));
                if (idSolicitud == null || activosPorSolicitud.containsKey(idSolicitud)) continue;
                int idWs = entero(fila.get("wsId"), -1);
                InstantaneaEstacion instantanea = ultimosEstados.get(idWs);
                if (instantanea != null && idSolicitud.equals(instantanea.idSolicitud)) {
                    recuperarActivo(instantanea);
                    if (activosPorSolicitud.containsKey(idSolicitud)) continue;
                }
                long actualizadoEn = 0;
                try {
                    String marca = texto(fila.get("updatedAt"));
                    if (marca == null || marca.isEmpty()) marca = texto(fila.get("createdAt"));
                    actualizadoEn = Instant.parse(marca).toEpochMilli();
                } catch (Exception ignorada) { }
                if (actualizadoEn > 0 && ahora - actualizadoEn < 60_000) continue;
                int idOperario = entero(fila.get("operatorId"), -1);
                Map<String, Object> evento = crearEvento(idSolicitud, idOperario, idWs, "FAILED",
                        "CENTRAL no pudo recuperar el estado de la solicitud después de una interrupción. No se repetirá automáticamente.", 0, 0, 0);
                enviarTerminal(evento);
                HiloCentral sesion = sesiones.get(idWs);
                if (sesion != null && sesion.sesionAbierta()) publicarParadaSeguridad(idWs, "STOP_IRRIGATION");
            }
        } catch (Exception e) { System.err.println("Error reconciliando solicitudes pendientes: " + e.getMessage()); }
    }

    private void publicarParadaSeguridad(int idWs, String tipo) {
        HiloCentral sesion = sesiones.get(idWs);
        if (sesion == null || !sesion.sesionAbierta()) return;
        encolarComando(idWs, tipo, "seguridad-" + UUID.randomUUID(), 0, 0);
    }

    /** Inicia un riego administrativo en una WS concreta o en todas las WS conectadas (wsId=0). */
    public boolean adminRiego(int idWs, int duracionSegundos) {
        if (idWs < 0) {
            System.out.println("El ID de WS debe ser positivo o 0 para todas las WS conectadas.");
            return false;
        }
        if (duracionSegundos < 1 || duracionSegundos > 86400) {
            System.out.println("Duración inválida (1-86400 s).");
            return false;
        }

        List<Integer> destinos = new ArrayList<>();
        if (idWs == 0) {
            for (Integer id : sesiones.keySet()) {
                HiloCentral sesion = sesiones.get(id);
                if (sesion != null && sesion.sesionAbierta() && estadoReciente(id)) destinos.add(id);
            }
        } else {
            destinos.add(idWs);
        }
        Collections.sort(destinos);
        if (destinos.isEmpty()) {
            System.out.println("No hay WS conectadas y con estado reciente para iniciar el riego.");
            return false;
        }
        boolean enviado = false;
        for (Integer id : destinos) enviado |= adminRiegoUnaWs(id, duracionSegundos);
        return enviado;
    }

    private boolean adminRiegoUnaWs(int idWs, int duracionSegundos) {
        Map<String, Object> ws = db.obtenerWS(idWs);
        HiloCentral sesion = sesiones.get(idWs);
        InstantaneaEstacion instantanea = ultimosEstados.get(idWs);
        if (estaClaveRevocada(idWs) || alertaClimaActivaPorWs.containsKey(idWs) ||
                controlesPendientes.containsKey(idWs) || ws == null || !"ACTIVADA".equalsIgnoreCase(texto(ws.get("state"))) ||
                sesion == null || !sesion.sesionAbierta() || !estadoReciente(idWs) ||
                instantanea == null || !"ACTIVADA".equals(instantanea.estado)) {
            System.out.println("WS " + idWs + ": omitida; no existe, no está conectada, tiene alerta/clave revocada o no está ACTIVADA.");
            return false;
        }

        RiegoActivo activo = new RiegoActivo("CENTRAL-" + UUID.randomUUID(), 0, idWs, duracionSegundos);
        activo.volumenBase = instantanea.litros;
        if (!db.guardarSolicitudSiNueva(activo.idSolicitud, 0, idWs, duracionSegundos)) {
            System.out.println("WS " + idWs + ": no se pudo guardar la solicitud administrativa; no se iniciará.");
            return false;
        }
        RiegoActivo previo = activosPorWs.putIfAbsent(idWs, activo);
        if (previo != null) {
            finalizarServicio(activo, "REJECTED", "La WS ya tiene un servicio en curso.");
            return false;
        }
        activosPorSolicitud.put(activo.idSolicitud, activo);
        db.actualizarEstadoSolicitud(activo.idSolicitud, "AUTHORIZED", null);
        publicarEvento(activo, "AUTHORIZED", "Riego iniciado desde el menú administrativo de CENTRAL.", false);

        encolarComando(idWs, "START_IRRIGATION", activo.idSolicitud, 0, duracionSegundos);
        activo.comandoEnviado = true;
        activo.comandoEnviadoEnMillis = System.currentTimeMillis();
        auditar("ADMIN_CENTRAL", "consola/gui", "RIEGO_ADMINISTRATIVO",
                "Riego administrativo encolado para WS " + idWs + " (" + duracionSegundos + " s).");
        System.out.println("Riego administrativo encolado para WS " + idWs + ".");
        return true;
    }

    /** Envía una orden a una WS concreta o a todas las WS conectadas (wsId=0). */
    public boolean adminOrden(String tipo, int idWs) {
        if (!Arrays.asList("BLOCK_WS", "ACTIVATE_WS", "STOP_IRRIGATION").contains(tipo)) {
            System.out.println("Orden administrativa desconocida: " + tipo);
            return false;
        }
        if (idWs < 0) {
            System.out.println("El ID de WS debe ser positivo o 0 para todas las WS conectadas.");
            return false;
        }

        List<Integer> ids = new ArrayList<>();
        if (idWs == 0) {
            for (Map.Entry<Integer, HiloCentral> entrada : sesiones.entrySet()) {
                if (entrada.getValue().sesionAbierta() && estadoReciente(entrada.getKey())) ids.add(entrada.getKey());
            }
        } else {
            HiloCentral sesion = sesiones.get(idWs);
            if (sesion != null && sesion.sesionAbierta() && estadoReciente(idWs)) ids.add(idWs);
        }
        Collections.sort(ids);
        if (ids.isEmpty()) {
            System.out.println("No hay WS conectadas y con estado reciente para esa orden.");
            return false;
        }

        for (Integer id : ids) {
            ControlPendiente pendiente = null;
            if ("BLOCK_WS".equals(tipo)) pendiente = new ControlPendiente(tipo, "FUERA_SERVICIO");
            else if ("ACTIVATE_WS".equals(tipo)) pendiente = new ControlPendiente(tipo, "ACTIVADA");
            if (pendiente != null) controlesPendientes.put(id, pendiente);

            encolarComando(id, tipo, "CENTRAL-" + UUID.randomUUID(), 0, 0);
            auditar("ADMIN_CENTRAL", "consola/gui", "ORDEN_" + tipo,
                    "Orden administrativa " + tipo + " enviada a WS " + id + ".");
            System.out.println(tipo + " encolada para WS " + id
                    + "; la WS no se considera en el nuevo estado hasta recibir confirmación.");
        }
        return true;
    }

    private void publicarLatido() {
        if (!ejecutando.get()) return;
        try {
            Map<String, Object> latido = new LinkedHashMap<>();
            latido.put("type", "CENTRAL_HEARTBEAT");
            latido.put("stations", sesiones.size());
            latido.put("createdAt", Instant.now().toString());
            productor.send(new ProducerRecord<>(TOPICO_LATIDO, "central", JSON.writeValueAsString(latido)));
        } catch (Exception e) {
            // Kafka puede estar temporalmente caído; el latido se reintenta en el siguiente ciclo.
        }
    }

    // ------------------------------------------------------------ Panel / consola

    public void panelSiCambia() { mostrarPanel(false); }

    public void mostrarPanel(boolean forzar) {
        List<Map<String, Object>> estaciones = db.listarWS();
        StringBuilder firma = new StringBuilder();
        StringBuilder texto = new StringBuilder();
        texto.append("\n================= PANEL WM_CENTRAL (").append(hora()).append(") =================\n");
        texto.append(String.format("%-4s %-22s %-32s %-12s %s%n",
                "ID", "UBICACIÓN", "ESTADO", "AGUA TOTAL", "DETALLE"));
        texto.append("--------------------------------------------------------------------------------\n");
        if (estaciones.isEmpty()) texto.append("No hay estaciones WS registradas.\n");

        for (Map<String, Object> fila : estaciones) {
            int id = entero(fila.get("wsId"), -1);
            if (id <= 0) continue;
            HiloCentral sesion = sesiones.get(id);
            InstantaneaEstacion instantanea = ultimosEstados.get(id);
            boolean enLinea = sesion != null && sesion.sesionAbierta() && estadoReciente(id) && instantanea != null;
            boolean revocada = Boolean.TRUE.equals(fila.get("claveRevocada")) || Boolean.TRUE.equals(clavesRevocadas.get(id));
            String estado = enLinea ? instantanea.estado : (revocada ? "FUERA_SERVICIO" : "DESCONECTADA");
            double aguaDb = numero(fila.get("volumeLitres"), 0);
            double agua = enLinea ? Math.max(instantanea.litros, aguaDb) : aguaDb;
            boolean reg = Boolean.TRUE.equals(fila.get("registrada"));
            String alertaClima = alertaClimaActivaPorWs.get(id);

            String detalle;
            if ("REGANDO".equals(estado) && instantanea != null) {
                RiegoActivo activo = activosPorWs.get(id);
                double servicio = activo != null ? Math.max(0, instantanea.litros - activo.volumenBase)
                        : instantanea.litros;
                detalle = "Caudal: " + fmt(instantanea.caudalLMin) + " L/min | Servicio: " + fmt(servicio)
                        + " L | Operario: " + (instantanea.idOperario > 0 ? instantanea.idOperario : "-");
            } else if ("FUGA".equals(estado)) {
                detalle = "Fuga/avería detectada; riego detenido";
            } else if ("FUERA_SERVICIO".equals(estado)) {
                if (revocada) detalle = "Out of Service (clave revocada; requiere reautenticación)";
                else if (alertaClima != null) detalle = "Out of Service (Clima: " + alertaClima + ")";
                else detalle = "Out of Service";
            } else if ("DESCONECTADA".equals(estado)) {
                detalle = reg ? "Sin conexión con el monitor (registrada en Registry)"
                        : "Sin conexión (NO registrada en Registry)";
            } else {
                detalle = "AES-256-GCM activo" + (alertaClima != null ? " | Clima: " + alertaClima : "");
            }

            texto.append(String.format("%-4d %-22s %s %-12s %s%n",
                    id, acotar(String.valueOf(fila.get("location")), 22),
                    estadoColoreado(estado), fmt(agua) + " L", detalle));
            firma.append(id).append('|').append(estado).append('|').append(revocada).append('|')
                    .append(alertaClima == null ? "" : alertaClima).append('|')
                    .append(Math.round(agua * 10)).append('|')
                    .append(enLinea ? Math.round(instantanea.caudalLMin * 10) : 0).append('|')
                    .append(enLinea ? instantanea.idOperario : -1).append(';');
        }
        texto.append("================================================================================\n");

        if (forzar || !firma.toString().equals(firmaPanel)) {
            firmaPanel = firma.toString();
            System.out.print(texto);
        }
    }

    private static String estadoColoreado(String estado) {
        String etiqueta;
        String color;
        switch (estado.toUpperCase(Locale.ROOT)) {
            case "ACTIVADA": etiqueta = "Available"; color = "\u001B[32m"; break;
            case "REGANDO": etiqueta = "Watering"; color = "\u001B[1;5;32m"; break;
            case "FUGA": etiqueta = "Leak"; color = "\u001B[31m"; break;
            case "FUERA_SERVICIO": etiqueta = "Out of Service"; color = "\u001B[38;5;208m"; break;
            case "DESCONECTADA": etiqueta = "Disconnected"; color = "\u001B[90m"; break;
            default: etiqueta = estado; color = "";
        }
        return color + pad(etiqueta, 32) + "\u001B[0m";
    }

    private static String pad(String texto, int ancho) {
        if (texto.length() >= ancho) return texto;
        StringBuilder sb = new StringBuilder(texto);
        while (sb.length() < ancho) sb.append(' ');
        return sb.toString();
    }

    private static String acotar(String texto, int maximo) {
        if (texto == null) return "";
        if (texto.length() <= maximo) return texto;
        return texto.substring(0, Math.max(0, maximo - 3)) + "...";
    }

    private static String hora() {
        return java.time.LocalTime.now().withNano(0).toString();
    }

    private static String fmt(double v) { return String.format(Locale.ROOT, "%.2f", v); }

    private static double numero(Object valor, double porDefecto) {
        if (valor instanceof Number) return ((Number) valor).doubleValue();
        try { return Double.parseDouble(String.valueOf(valor)); }
        catch (Exception e) { return porDefecto; }
    }

    public List<Map<String, Object>> listarWS() { return db.listarWS(); }

    public List<VistaEstacion> vistaEstaciones() {
        List<Map<String, Object>> estaciones = db.listarWS();
        List<VistaEstacion> vista = new ArrayList<>();
        for (Map<String, Object> fila : estaciones) {
            int id = entero(fila.get("wsId"), -1);
            if (id <= 0) continue;

            HiloCentral sesion = sesiones.get(id);
            InstantaneaEstacion instantanea = ultimosEstados.get(id);
            boolean enLinea = sesion != null && sesion.sesionAbierta() && estadoReciente(id) && instantanea != null;
            boolean revocada = Boolean.TRUE.equals(fila.get("claveRevocada")) || Boolean.TRUE.equals(clavesRevocadas.get(id));
            boolean registrada = Boolean.TRUE.equals(fila.get("registrada"));
            String alertaClima = alertaClimaActivaPorWs.get(id);
            if (alertaClima == null && Boolean.TRUE.equals(fila.get("alertaClima"))) {
                alertaClima = texto(fila.get("motivoClima"));
            }

            String estado = enLinea ? instantanea.estado : (revocada ? "FUERA_SERVICIO" : "DESCONECTADA");
            double aguaDb = numero(fila.get("volumeLitres"), 0);
            double agua = enLinea ? Math.max(instantanea.litros, aguaDb) : aguaDb;
            double caudal = enLinea ? instantanea.caudalLMin : 0;
            long segundos = enLinea ? instantanea.segundos : 0;
            int idOperario = enLinea ? instantanea.idOperario : 0;
            String idSolicitud = enLinea ? instantanea.idSolicitud : null;

            RiegoActivo activo = activosPorWs.get(id);
            double servicio = enLinea && activo != null
                    ? Math.max(0, instantanea.litros - activo.volumenBase) : 0;

            ControlPendiente pendiente = controlesPendientes.get(id);
            vista.add(new VistaEstacion(id, String.valueOf(fila.get("location")), estado, enLinea,
                    agua, caudal, servicio, segundos, idOperario, idSolicitud,
                    pendiente == null ? null : pendiente.tipoComando,
                    registrada, revocada, alertaClima));
        }
        return vista;
    }

    private boolean estadoReciente(int idWs) {
        InstantaneaEstacion instantanea = ultimosEstados.get(idWs);
        return instantanea != null && System.currentTimeMillis() - instantanea.vistoEnMillis <= ANTIGUEDAD_MAXIMA_ESTADO_MS;
    }

    private List<Map<String, Object>> listarWsDisponiblesEnLinea() {
        List<Map<String, Object>> disponibles = db.listarWSDisponibles();
        disponibles.removeIf(ws -> {
            int id = entero(ws.get("wsId"), -1);
            HiloCentral sesion = sesiones.get(id);
            InstantaneaEstacion instantanea = ultimosEstados.get(id);
            return sesion == null || !sesion.sesionAbierta() || !estadoReciente(id) ||
                    estaClaveRevocada(id) || alertaClimaActivaPorWs.containsKey(id) ||
                    instantanea == null || !"ACTIVADA".equals(instantanea.estado) ||
                    activosPorWs.containsKey(id) || controlesPendientes.containsKey(id);
        });
        return disponibles;
    }

    public List<Map<String, Object>> listarOperarios() { return db.listarOperarios(); }

    public boolean registrarOperario(int id, String nombre) {
        boolean ok = db.registrarOperario(id, nombre);
        if (ok) {
            auditar("ADMIN_CENTRAL", "consola/gui", "ALTA_OPERARIO",
                    "Operario " + id + " (" + nombre + ") registrado.");
        }
        return ok;
    }

    public boolean buscarOperario(int id) { return db.buscarOperario(id); }
    public boolean estaEjecutando() { return ejecutando.get(); }

    @Override public void close() {
        if (!ejecutando.compareAndSet(true, false)) return;
        planificador.shutdownNow();
        if (hiloKafka != null) hiloKafka.interrupt();
        List<HiloCentral> sesionesAbiertas = new ArrayList<>(sesiones.values());
        for (HiloCentral s : sesionesAbiertas) s.cerrarDesdeReemplazo();
        for (HiloCentral s : sesionesAbiertas) {
            if (s != Thread.currentThread()) {
                try { s.join(1500L); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
            }
        }
        sesiones.clear();
        buzonSalida.shutdown();
        try { buzonSalida.awaitTermination(3, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        try { productor.close(Duration.ofSeconds(5)); } catch (Exception ignorada) { }
    }

    private static boolean esTerminal(String estado) {
        if (estado == null) return false;
        return Arrays.asList("COMPLETED", "REJECTED", "FAILED", "CANCELLED").contains(estado.toUpperCase(Locale.ROOT));
    }
    private static String texto(Object x) { return x == null ? null : String.valueOf(x); }
    private static String vacioANulo(String x) { return x == null || x.trim().isEmpty() ? null : x; }
    private static int entero(Object x, int porDefecto) {
        if (x instanceof Number) return ((Number) x).intValue();
        try { return Integer.parseInt(String.valueOf(x)); } catch (Exception e) { return porDefecto; }
    }
    private static Throwable causaRaiz(Throwable e) { Throwable c = e; while (c.getCause() != null && c.getCause() != c) c = c.getCause(); return c; }
    private static void dormir(long ms) { try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); } }

    private static boolean marcaTiempoFresca(Object valor) {
        if (valor == null) return false;
        try {
            long marca = Instant.parse(String.valueOf(valor)).toEpochMilli();
            long ahora = System.currentTimeMillis();
            return marca >= ahora - TimeUnit.MINUTES.toMillis(5)
                    && marca <= ahora + TimeUnit.MINUTES.toMillis(15);
        } catch (Exception e) {
            return false;
        }
    }

    private static final class ControlPendiente {
        final String tipoComando;
        final String estadoEsperado;
        final long creadoEnMillis = System.currentTimeMillis();
        ControlPendiente(String tipoComando, String estadoEsperado) {
            this.tipoComando = tipoComando;
            this.estadoEsperado = estadoEsperado;
        }
    }

    private static final class RiegoActivo {
        final String idSolicitud; final int idOperario; final int idWs; final int duracionSegundos;
        final long creadoEnMillis = System.currentTimeMillis();
        final AtomicBoolean terminal = new AtomicBoolean(false);
        volatile boolean iniciado; volatile long iniciadoEnMillis;
        volatile boolean comandoEnviado; volatile long comandoEnviadoEnMillis;
        volatile double ultimoCaudal; volatile double ultimoVolumen; volatile long ultimoTiempo;
        volatile double volumenBase;
        RiegoActivo(String idSolicitud, int idOperario, int idWs, int duracionSegundos) {
            this.idSolicitud = idSolicitud; this.idOperario = idOperario; this.idWs = idWs;
            this.duracionSegundos = duracionSegundos;
            this.ultimoVolumen = 0.0;
        }
    }

    /** Datos de una estación para la vista gráfica de WM_Central. */
    public static final class VistaEstacion {
        public final int idWs;
        public final String ubicacion;
        public final String estado;
        public final boolean enLinea;
        public final double litros;
        public final double caudalLMin;
        public final double litrosServicio;
        public final long segundos;
        public final int idOperario;
        public final String idSolicitud;
        public final String controlPendiente;
        public final boolean registrada;
        public final boolean claveRevocada;
        public final String alertaClima;

        VistaEstacion(int idWs, String ubicacion, String estado, boolean enLinea,
                      double litros, double caudalLMin, double litrosServicio,
                      long segundos, int idOperario, String idSolicitud, String controlPendiente,
                      boolean registrada, boolean claveRevocada, String alertaClima) {
            this.idWs = idWs;
            this.ubicacion = ubicacion;
            this.estado = estado;
            this.enLinea = enLinea;
            this.litros = litros;
            this.caudalLMin = caudalLMin;
            this.litrosServicio = litrosServicio;
            this.segundos = segundos;
            this.idOperario = idOperario;
            this.idSolicitud = idSolicitud;
            this.controlPendiente = controlPendiente;
            this.registrada = registrada;
            this.claveRevocada = claveRevocada;
            this.alertaClima = alertaClima;
        }
    }

    private static final class InstantaneaEstacion {
        final int idWs; final String estado; final double caudalLMin; final double litros;
        final long segundos; final String idSolicitud; final int idOperario; final long vistoEnMillis;
        InstantaneaEstacion(int id, String e, double c, double l, long s, String r, int o, long t) {
            idWs = id; estado = e; caudalLMin = c; litros = l; segundos = s; idSolicitud = r; idOperario = o; vistoEnMillis = t;
        }
        InstantaneaEstacion conEstado(String e) { return new InstantaneaEstacion(idWs, e, caudalLMin, litros, segundos, idSolicitud, idOperario, System.currentTimeMillis()); }
    }
}
