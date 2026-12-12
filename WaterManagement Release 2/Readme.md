# Water Management (SD 26/27) — Release 2

Ejecuta los comandos desde la carpeta `WaterManagement Release 2`. Compila una vez en cada PC y abre cada módulo en una ventana de CMD distinta. Central, API Central, Registry, Kafka y el Front ya se ejecutan en AWS.

```cmd
:: Ambos PCs — compilar
powershell -ExecutionPolicy Bypass -File scripts\build.ps1

:: PC1 — operario de campo y control meteorológico
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 fo-aws 23
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 wm-w-aws
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 central-vnc 5901

:: PC2 — motor y monitor de la estación
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 ws-eng localhost 16000 state
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 ws-mon-aws 16000 localhost 5000 77 "Alicante, ES" 12.0
```

Usa un ID de operario registrado (`23` en el ejemplo) y el ID de tu estación (`77` en el ejemplo). Deja abiertas las ventanas SSH que abre el lanzador mientras haces las pruebas.

**Ventana de WM_Central:** descarga [TigerVNC Viewer](https://sourceforge.net/projects/tigervnc/). Ejecuta `central-vnc 5901` con el comando del bloque anterior, deja la consola abierta y conecta el visor a `localhost::5901`. Si usas otro puerto local, indica ese mismo puerto en el visor.

**Panel web:** [Abrir Water Management](https://13-50-182-141.sslip.io).

---

# Water Management (SD 26/27 - Release 1)

Sistema de gestión de riego inteligente distribuido en tres procesos independientes:

- **WM_Central**: servicio central. Escucha en un socket el protocolo de monitores
  (`WM_Central`), valida y persiste las solicitudes de riego enviadas por el operario
  (WM_FO) a través de Kafka, y publica los eventos de resultado en el topic de respuestas.

- **WM_WS**: estación de agua compuesta por dos procesos.
  - **WM_WS_M (monitor)**: se autentica contra WM_Central (`ENQ`/`ACK` + `HELLO`), envía
    telemetría (`STATUS`) cada segundo y recibe órdenes (`CMD`) incorporadas por WM_Central
    en la respuesta a la telemetría.
  - **WM_WS_E (motor)**: escucha en un puerto propio, ejecuta el riego simulado,
    conserva el volumen acumulado y persiste el resultado final pendiente de confirmación.

- **WM_FO**: operador de campo. Se conecta a Kafka, consulta las estaciones disponibles,
  publica solicitudes de riego y consume los eventos de resultado, avisando cuando
  WM_Central deja de enviar latidos.

## Funcionalidad verificada

- Autenticación y aceptación/rechazo de monitores contra WM_Central (`WM_WS_ALLOWED_IDS`,
  `WM_WS_REQUIRE_KNOWN`).
- Estados de la estación con etiquetas y colores del panel: **Available** (verde),
  **Watering** (verde intermitente, con caudal, litros del servicio y operario), **Leak**
  (rojo), **Out of Service** (naranja, texto literal) y **Disconnected** (gris).
- Flujo completo de un riego: `CHECKING` → `AUTHORIZED` → `STARTED` → `PROGRESS` → `COMPLETED`
  (o `FAILED` / `REJECTED`).
- Bloqueo y activación desde WM_Central; aborto automático del riego en caso de fuga.
- Latido de WM_Central a `wm.central.latido`; WM_FO avisa al operario si deja de llegar.
- Persistencia del motor (`WM_WS_STATE_DIR`) y del acumulado de litros; el volumen
  suministrado nunca disminuye.
- Recuperación ante caídas: monitor, motor, CENTRAL, broker y operador.

## Interfaz gráfica (Swing)

Cada módulo incluye una ventana Swing que se abre automáticamente cuando hay un
escritorio disponible. No requiere dependencias adicionales (Swing forma parte del JDK)
ni un IDE: basta con lanzar el módulo desde la línea de comandos.

- **WM_Central**: panel de estaciones en tarjetas con los colores exigidos. Muestra
  **Available** (verde), **Watering** (verde intermitente con caudal, litros del servicio,
  tiempo y operario), **Leak** (rojo), **Out of Service** (naranja y texto literal) y
  **Disconnected** (gris). Incluye formularios para registrar operarios, iniciar riegos y
  enviar órdenes de bloqueo, activación y parada. El panel se refresca cada segundo.
- **WM_FO**: pestañas de riego manual, servicios desde fichero y WS disponibles, con
  registro de eventos de CENTRAL y avisos de estado de Kafka y del latido de la central.
  Los servicios de fichero se envían en orden con la pausa de 4 segundos.
- **WM_WS_M (monitor)**: tarjeta con el estado real de la estación, indicadores de enlace
  con CENTRAL y con el motor, y botones para riego local, bloqueo, activación y parada.
- **WM_WS_E (motor)**: tarjeta con el estado del motor, volumen acumulado, litros del
  servicio, informe pendiente y botones para simular una avería KO o un motor sin
  respuesta.

La interfaz y la consola comparten la misma lógica: los botones equivalen a las opciones
del menú. Si no hay escritorio (Docker, servidores, sesiones sin pantalla) o si se define
`WM_GUI=false`, el módulo arranca en modo consola/headless con el panel y el menú de
siempre. Los Dockerfiles y `docker-compose.yml` ya fijan `WM_GUI=false`.

## Protocolo

- Control: `ENQ` → `ACK`/`NACK` → respuesta.
- Datos: trama `STX ... ETX LRC` para telemetría (`STATUS`) y órdenes (`CMD`).
- La respuesta a cada `STATUS` llega como `ACK#STATUS#OK#<JSON con #CMD#...>`.
- El motor confirma mediante `POLL#1#<requestId>` / respuesta `STATUS` (petición-respuesta,
  sin ACK duplicado).
- Las órdenes se anexan a la respuesta del estado como `ACK#STATUS#OK#CMD#TIPO|requestId|operario|duracion#...`.
- Kafka (FO ↔ CENTRAL): `wm.riego.solicitudes` (`RIEGO_REQUEST`, `LIST_AVAILABLE_WS`,
  `CONSULTAR_ESTADO`) y `wm.riego.respuestas` (`RIEGO_EVENT`, `AVAILABLE_WS_LIST`). Con
  `CONSULTAR_ESTADO` el operario recupera el resultado de un riego que quedó pendiente
  tras cerrarse durante el servicio; CENTRAL responde con el evento terminal guardado o
  con el estado actual de la solicitud.

## Configuración

### WM_Central

```
java ServidorCentral [puertoSocket] [ipBroker] [puertoBroker] [rutaSQLite]
```

Variables de entorno: `WM_CENTRAL_PORT` (5000), `WM_KAFKA_HOST` (localhost), `WM_KAFKA_PORT`
(9092), `WM_DB_PATH` (database/watermanagement.db), `WM_WS_ALLOWED_IDS`.

### WM_WS

```
java WM_WS_M <puertoMotor> <ipCentral> <puertoCentral> <idWS> <ubicacion> <caudalLMin> [intervaloMs]
java WM_WS_E <ipMonitor> <puertoMonitor> [dirEstado]
```

Variables de entorno: `WM_MONITOR_PORT` (6000), `WM_CENTRAL_HOST` (localhost), `WM_CENTRAL_PORT`
(5000), `WM_WS_ID` (1), `WM_WS_LOCATION`, `WM_WS_FLOW`, `WM_STATUS_INTERVAL_MS`,
`WM_MONITOR_HOST`, `WM_WS_STATE_DIR`.

### Interfaz

Variable común a WM_Central, WM_FO, WM_WS_M y WM_WS_E: `WM_GUI` (`false`/`0`/`no`/`off`
fuerza el modo consola; cualquier otro valor deja que se use la ventana si hay escritorio).

### WM_FO

```
java WM_FO [ipBroker] [puertoBroker] [idOperario]
```

Variables de entorno: `WM_KAFKA_HOST` (localhost), `WM_KAFKA_PORT` (9092), `WM_FO_ID` (1),
`WM_FO_MANAGE_TOPICS`, `WM_FO_TIMEOUT_SECONDS`.

## Ejecución

### Requisitos

- JDK 11+ (recomendado 17) y Maven o `javac` con las librerías de Kafka/Jackson/SQLite
  disponibles en `WaterManagement/lib` o descargadas.

### 1. Compilar

```bash
cd WaterManagement
javac --release 11 -encoding UTF-8 -cp "lib/*" -d WM_Central/out WM_Central/src/*.java
javac --release 11 -encoding UTF-8 -cp "lib/*" -d WM_FO/out WM_FO/src/*.java
javac -encoding UTF-8 -d WM_WS/bin WM_WS/src/*.java
```

### 2. Desplegar sin Docker

```bash
# Kafka (KRaft, local) -> ver scripts/docker o descarga de apache/kafka
java -cp "WM_Central/out:lib/*" ServidorCentral 5000 localhost 9092
java -cp "WM_WS/bin" WM_WS_E localhost 16000 ./state
java -cp "WM_WS/bin" WM_WS_M 16000 localhost 5000 1 "Jardin principal" 12.0
java -cp "WM_FO/out:lib/*" WM_FO localhost 9092 1
```

En Windows se incluyen los mismos comandos como scripts:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\build.ps1
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 central 5000 localhost 9092
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 ws-eng localhost 16000 state
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 ws-mon 16000 localhost 5000 1 "Jardin principal" 12.0
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 fo localhost 9092 1
```

Con escritorio se abre la ventana de cada módulo. Para forzar el modo consola (por
ejemplo, al lanzar los procesos en segundo plano) basta con definir `WM_GUI=false`:

```powershell
$env:WM_GUI='false'
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 central 5000 localhost 9092
```

### 3. Despliegue con Docker

```bash
cd WaterManagement
docker build -f WM_Central/Dockerfile -t wm-central .
docker build -f WM_WS/Dockerfile -t wm-ws .
docker build -f WM_FO/Dockerfile -t wm-fo .
docker compose up -d --build
docker compose run --rm fo
```

La estación se ejecuta con `WM_ROLE=both` (monitor + motor), `WM_ROLE=monitor` o
`WM_ROLE=engine`. Para varios WS, duplique los servicios y ajuste `WM_WS_ID`.

## Estructura del repositorio

```
WaterManagement/
  WM_Central/    # central + panel + admin
  WM_WS/         # monitor + motor
  WM_FO/         # operador
  prompts/       # prompts de la practica
  Readme.md      # este documento
  Nombres.txt    # autores
  docker/        # docker-compose.yml
  lib/           # librerias de terceros usadas en compilacion local
  database/      # SQLite
```

## Pruebas realizadas

1. Integracion WM_FO -> Kafka -> WM_Central -> WM_WS -> WM_WS_E completo (riego 10 s:
   AVAILABLE -> Watering -> STARTED/PROGRESS -> COMPLETED con volumen de servicio).
2. Latido: la caida de WM_Central se detecta en WM_FO ("Imposible conectar con
   WM_Central").
3. Resiliencia: monitor caido -> Disconnected; motor KO -> Leak y aborto del riego;
   recuperacion -> Available con volumen conservado; bloqueo -> Out of Service; activacion.
4. Caida del motor durante un riego -> fuga -> reinicio conserva el volumen acumulado.
5. Caida del FO durante un riego -> el riego continúa y, al reiniciar el operario, se
   recupera y muestra el resultado final (`CONSULTAR_ESTADO` + fichero de pendientes).

## Release 2 — Nuevos módulos

Además de la base de la Release 1, este repositorio añade los componentes de la segunda
fase (SOA + REST + seguridad):

- **WM_Registry** (`WM_Registry/`): alta/baja/autenticación de WS por API REST (Maven).
- **WM_W** (`WM_W/`): Weather Control Office; consulta OpenWeather cada 4 s (Maven).
- **WM_API_Central** (`WM_API_Central/`): API REST que lee la SQLite compartida y expone el
  estado del sistema, y recibe las alertas de WM_W.
- **Front** (`Front/`): página web (Node.js + Express) que consulta `WM_API_Central` por HTTP.

### WM_API_Central

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/api/estaciones` | WS registradas (id, ubicación, estado, litros, última conexión) |
| GET | `/api/operarios` | operarios (FO) |
| GET | `/api/riegos` | riegos en curso |
| GET | `/api/clima` | alertas climáticas (tabla `AlertaClima`) |
| GET | `/api/resumen` | agregado de todo (para el dashboard) |
| PUT | `/api/alerta` | WM_W notifica una alerta o su cancelación |

Parámetros: `WM_API_PORT` (8080), `WM_DB_PATH` (database/watermanagement.db).

### Front

Dashboard con el estado de las WS (colores), operarios, riegos en curso y clima/alertas.
Se actualiza cada 3 s y permite cambiar la API con `?api=http://IP:puerto`.

```powershell
powershell -ExecutionPolicy Bypass -File scripts\build.ps1
powershell -ExecutionPolicy Bypass -File scripts\run.ps1 api-central 8080
cd Front
npm install
npm start        # http://localhost:3000
```

### Meteorología en el PC de laboratorio 1

Desde la carpeta `WM_W`, copia `.env.example` a `.env` en cada equipo nuevo.
Rellena `WM_OPENWEATHER_API_KEY` con tu clave y ajusta `WM_API_CENTRAL_URL` a la dirección de la API desplegada.
Arranca con `docker compose run --build --rm weather`. El menú permite cambiar de ciudad y los cambios se guardan en `config/cities.json`.

### Despliegue de la Release 2 con Docker

En EC2, usar el mismo proyecto Compose y el volumen Kafka de la instalación existente.
Configurar en el entorno de Compose `WM_PUBLIC_HOST=13.50.182.141`,
`WM_PUBLIC_SAN=ip:13.50.182.141` y `WM_DATABASE_DIR=/home/ubuntu/SD/WaterManagement/database`.
Hacer una copia consistente de SQLite antes de sustituir la Central. Desde la carpeta
`docker`, arrancar la parte cloud con `docker compose up -d --build kafka central registry api-central front`.
El panel escucha en el puerto 3000 y consulta la API del mismo servidor en el puerto 8080.
La Central atiende a las estaciones en 5000 y Kafka anuncia el puerto externo 19092.

Para confiar en el Registry, exportar su certificado público en EC2 con
`docker compose exec -T registry keytool -exportcert -rfc -alias wm-registry -keystore /certs/registry.p12 -storepass wm-registry-2026 > registry.crt`.
Transferir ese certificado por SSH al PC 2 e importarlo con
`keytool -importcert -alias wm-registry -file registry.crt -keystore registry-trust.p12 -storetype PKCS12 -storepass changeit`.
Montar ese almacén en el monitor como `/trust/registry-trust.p12` y definir
`JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStore=/trust/registry-trust.p12 -Djavax.net.ssl.trustStorePassword=changeit`.
Configurar `WM_REGISTRY_URL=https://13.50.182.141:8443` y `WM_CENTRAL_HOST=13.50.182.141`.
Cada estación necesita un ID propio y almacenamiento persistente independiente para su credencial.
En el PC 1 los FO usan `WM_KAFKA_HOST=13.50.182.141`, `WM_KAFKA_PORT=19092` y un ID por operario.

En el PC 2, guardar el almacén público en `docker/registry-trust.p12` y definir
`WM_WS_ID` y `WM_WS_LOCATION` en la terminal. Desde `docker` ejecutar
`docker compose -p estacion1 -f station.yaml up -d --build`.
Para otra estación, cambiar el ID, la ubicación y el proyecto (por ejemplo `-p estacion2`).
Motor y monitor comparten loopback y se ejecutan como procesos independientes.
El menú de reautenticación está en `docker compose -p estacion1 -f station.yaml attach monitor`.
En EC2, para abrir la consola de Central, habilitar entrada interactiva en su servicio
y usar `docker compose attach central`. Desacoplarse con Ctrl-P seguido de Ctrl-Q.
En el PC 1 construir el FO desde la raíz de Release 2 con
`docker build -f WM_FO/Dockerfile -t wm-fo .` y abrir una terminal por operario:
`docker run --rm -it -e WM_FO_ID=1 -e WM_KAFKA_HOST=13.50.182.141 -e WM_KAFKA_PORT=19092 wm-fo`.
Registrar antes ese ID desde el menú de Central.

### EC2 en uso y acceso desde el laboratorio

El proyecto `wm2` utiliza `docker/ec2.override.yaml` y la red Docker existente
`docker_default`, donde ya funciona Kafka. En el directorio de despliegue de EC2,
`ec2.env` contiene la ruta de SQLite, el SAN público y la contraseña privada del Registry.
Para reconstruir y actualizar los servicios usar, desde ese directorio:

```sh
docker compose -p wmreview -f docker/docker-compose.yml build central registry api-central front
docker compose --env-file ec2.env -p wm2 -f docker/docker-compose.yml -f docker/ec2.override.yaml up -d --no-deps --no-build central registry api-central front
```

Front, API y Registry escuchan en loopback en EC2. Para abrir el panel desde un
equipo autorizado, mantener una terminal con el túnel abierto y visitar
`http://127.0.0.1:3000` en el navegador:

```sh
ssh -N -i RUTA_DE_LA_CLAVE -L 3000:127.0.0.1:3000 -L 8080:127.0.0.1:8080 -L 8443:127.0.0.1:8443 ubuntu@13.50.182.141
```

En equipos Linux con Docker, el túnel para los contenedores debe escuchar en la
dirección del host accesible desde Docker. Usar esa dirección al configurar el
túnel y restringir el acceso a la máquina del laboratorio. El certificado activo incluye host.docker.internal. Copiar el certificado público actualizado desde /home/ubuntu/wm-release2-110c4a4/registry.crt e importarlo en el almacén del monitor antes de iniciar el PC 2.
