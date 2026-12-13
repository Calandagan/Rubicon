# Plan de Arquitectura e Implementación: `remote-compute-mcp`

Sistema local de cómputo remoto orientado a baja huella de recursos para descargar simulaciones, entrenamientos y pruebas de redes neuronales desde tu PC principal (**PC 1**) hacia tu segundo PC (**PC 2**) mediante un servidor **MCP** conectado a Antigravity.

---

## 1. Resumen Ejecutivo y Objetivos

### 1.1 Propósito del Sistema
Permitir que tú y el agente de IA (Antigravity) en **PC 1** envíen código, ejecuten entrenamientos o simulaciones (PyTorch u otros scripts) en **PC 2**, supervisen su progreso en vivo, cancelen experimentos que diverjan y recuperen métricas, checkpoints y gráficas de vuelta en **PC 1**, todo dentro de la red local (LAN) y sin degradar el rendimiento de ninguno de los dos equipos.

### 1.2 Topología de Hardware y Roles

| Nodo | Rol | Sistema Operativo | Hardware Relevante | Toolchains Verificados en Host |
| :--- | :--- | :--- | :--- | :--- |
| **PC 1** (Control / Cliente) | Ejecuta Antigravity, edita código y aloja el servidor MCP local (`stdio`) | Windows | NVIDIA RTX 3060 | Python 3.12, Node.js (`go`, `rustc`, `cargo`, `uv` no instalados actualmente) |
| **PC 2** (Nodo de Cómputo / Worker) | Ejecuta el daemon `compute-worker` y corre las cargas pesadas | Dual Boot: **Linux CachyOS** + **Windows** | AMD Ryzen 7 5800X3D, 32 GB RAM, AMD Radeon **RX 9070 XT** (16 GB VRAM, RDNA 4) | Dual boot configurable (ROCm en CachyOS) |

### 1.3 Objetivos Funcionales
1. **Control directo desde la IA (MCP):** exponer herramientas claras para consultar salud del nodo, sincronizar proyectos, lanzar trabajos, leer logs incrementales, cancelar ejecuciones y descargar artefactos.
2. **Sincronización incremental rápida:** transferir únicamente archivos modificados (delta sync), excluyendo entornos virtuales, cachés y pesos pesados por defecto.
3. **Aislamiento de cargas:** evitar colisiones de VRAM ejecutando un trabajo de GPU a la vez, mientras se permiten tareas ligeras de CPU en paralelo si se desea.
4. **Cancelación garantizada sin fugas:** al abortar un entrenamiento (por ejemplo PyTorch con `DataLoader(num_workers > 0)`), terminar todo el árbol de procesos y liberar inmediatamente RAM y VRAM.
5. **Soporte transparente de Dual Boot:** el mismo protocolo, misma IP LAN y mismo token funcionan tanto si PC 2 arrancó en **CachyOS** como en **Windows**, detectando automáticamente qué aceleradores están activos.

### 1.4 Presupuesto Estricto de Recursos de la Herramienta (Resource Budget)
La prioridad no funcional número uno es que **la herramienta de orquestación sea prácticamente invisible** para el sistema operativo, dejando el ~100 % de CPU, RAM, I/O y VRAM para las simulaciones y el uso normal de ambos PCs.

| Componente y Estado | RAM (RSS Máxima) | CPU | VRAM | I/O y Red |
| :--- | :--- | :--- | :--- | :--- |
| **`compute-worker` (PC 2) en reposo** | **< 15 MB** (Go) / < 35 MB (Python stdlib) | **≈ 0.00 %** (bloqueado en eventos del SO, sin polling) | **0 MB** | 0 B/s en disco y red |
| **`compute-worker` (PC 2) durante sync / descarga masiva** | **< 45 MB** pico (streaming con buffers fijos de 64 KB) | Prioridad degradada (`nice +10` / `BELOW_NORMAL`) | **0 MB** | Compresión rápida selectiva solo en texto; bypass en binarios |
| **`compute-worker` (PC 2) ejecutando entrenamiento** | **< 20 MB** constantes (logs van a disco + ring buffer de 64 KB) | **< 0.1 %** (espera pasiva sobre `wait4` / `WaitForSingleObject`) | **0 MB** propios | Sin escritura síncrona innecesaria |
| **`remote-compute-mcp` (PC 1) en reposo** | **< 12 MB** (Go) / < 30 MB (Python stdlib) | **≈ 0.00 %** (esperando en `stdin`) | **0 MB** | Arranque en frío **< 15 ms** (Go) |
| **Latencia de sync incremental** (cambio en pocos scripts `.py`) | N/A | Mínima | **0 MB** | **< 1 segundo** en LAN Ethernet |

---

## 2. Decisiones de Diseño para Optimización de Recursos

### 2.1 Comparativa de Stack de Implementación

| Criterio | Opción A: **Go (Binario Único Estático)** *(Recomendada)* | Opción B: **Python 3.12 Ultra-Ligero** *(Stdlib puro en Worker)* |
| :--- | :--- | :--- |
| **RAM en reposo (Worker / MCP)** | **~8–14 MB** / **~6–12 MB** | ~25–38 MB / ~22–32 MB |
| **CPU en reposo** | ≈ 0.00 % (epoll / IOCP nativo en runtime) | ≈ 0.00 % (`selectors` / `http.server` con socket blocking) |
| **Arranque en frío (MCP)** | **< 15 ms** | ~60–120 ms |
| **Dependencias en PC 2** | **0** (binario único `compute-worker` en CachyOS y `compute-worker.exe` en Windows) | Requiere Python 3.12 instalado en ambos SOs del dual boot + gestión de deps si se usa SDK MCP en PC 1 |
| **Aislamiento frente a PyTorch/ROCm** | Total: jamás comparte entorno ni librerías con los proyectos ML | Bueno si no instala paquetes ML, pero depende del intérprete del sistema |
| **Requisito previo en PC 1** | Instalar Go (`winget install GoLang.Go` en PC 1; en CachyOS `sudo pacman -S go`). Cross-compilation de Linux desde Windows con `GOOS=linux GOARCH=amd64`. | Ninguno en PC 1 (Python 3.12 ya verificado) |

> **Recomendación técnica:** Usar **Go** para ambos binarios (`compute-worker` y `remote-compute-mcp`). Su consumo de memoria es ~3× menor que Python, compila a ejecutables estáticos sin dependencias externas para CachyOS y Windows desde un solo comando, y evita cualquier conflicto con entornos virtuales de PyTorch/ROCm. Si prefieres no instalar ningún compilador adicional, **Opción B** sigue siendo viable manteniendo cero dependencias pesadas en el worker (`http.server` + `sqlite3` + `selectors` de stdlib).

### 2.2 Tecnologías Descartadas Explícitamente
- **Docker / Docker Desktop:** descartado por consumir 2–4 GB de RAM constantes en Windows (WSL2/VM) y añadir sobrecarga de red/volúmenes y complejidad innecesaria con ROCm passthrough.
- **Electron o Panel Web permanente (React/Vite + servidor backend pesado):** descartado porque un frontend + navegador consume cientos de MB de RAM sin aportar valor cuando el canal principal es Antigravity vía MCP.
- **Celery + Redis / RabbitMQ:** descartado por requerir múltiples daemons en memoria para una cola local entre dos máquinas.
- **FastAPI + Uvicorn + Pydantic + psutil:** descartados si se opta por minimizar memoria; aunque cómodos, añaden ~45–90 MB de RSS base en Python frente a un binario Go o stdlib puro.
- **Importar `torch` o `tensorflow` dentro del daemon worker:** estrictamente prohibido. Solo `import torch` consume 350–600 MB de RAM y puede inicializar contextos de GPU que reservan cientos de MB de VRAM permanentemente.
- **Polling periódico de `rocm-smi` o `nvidia-smi`:** descartado. Lanzar subprocesos de monitoreo cada segundo despierta la GPU de estados de bajo consumo (D3cold) y genera picos de CPU.

### 2.3 Los 10 Principios de Ingeniería de Bajo Consumo

1. **VRAM = 0 MB Garantizado:**
   - El worker **nunca** importa frameworks de ML ni enlaza librerías HIP/ROCm/CUDA.
   - En **CachyOS (Linux)**, la telemetría de la RX 9070 XT se lee directamente de archivos virtuales del kernel (`sysfs`), lo cual tarda **< 0.2 ms**, no crea subprocesos y no asigna memoria en GPU:
     - VRAM usada/total: `/sys/class/drm/card*/device/mem_info_vram_used` y `mem_info_vram_total`
     - Uso de GPU (%): `/sys/class/drm/card*/device/gpu_busy_percent`
     - Temperatura y potencia: `/sys/class/drm/card*/device/hwmon/hwmon*/temp1_input` y `power1_average`
   - En **Windows**, la consulta se ejecuta **únicamente bajo demanda** (al llamar `worker_status`), usando lectura ligera (contadores DXGI/PDH o fallback sin subprocesos pesados) y con caché TTL de 2–3 segundos para evitar consultas repetidas en ráfagas.

2. **Arquitectura 100 % Event-Driven (0 % CPU en Reposo):**
   - Cero `while True: sleep(0.5)` para vigilar procesos, sockets o archivos.
   - El servidor HTTP espera bloqueado en `epoll` (Linux) / `IOCP` (Windows).
   - Al lanzar un job, la goroutine/hilo supervisor bloquea pasivamente en la syscall del SO (`wait4` / `WaitForSingleObject`) hasta que el proceso termina o recibe una señal de cancelación.

3. **Streaming I/O Acotado (Zero-OOM):**
   - Todas las transferencias HTTP (subida de sync, lectura de logs, descarga de artefactos) usan copias en streaming con buffers fijos reutilizables (`sync.Pool` de buffers de **64 KB**).
   - Ningún endpoint carga archivos o respuestas completas en RAM, sin importar si un checkpoint pesa 50 KB o 4 GB.

4. **Logs a Disco + Ring Buffer Circular Pequeño:**
   - Los descriptores `stdout` y `stderr` del proceso hijo se conectan directamente a un archivo secuencial en disco (`runs/<job_id>/run.log`) y pasan simultáneamente por un **ring buffer circular fijo de 64 KB** en RAM para responder consultas rápidas de "últimas líneas" sin abrir ni escanear archivos grandes.
   - Límite de tamaño configurable por log (ej. 50 MB máx. o rotación) para evitar que un script con `print()` dentro de un bucle infinito llene el SSD.

5. **Delta Sync Inteligente y Compresión Selectiva:**
   - Antes de subir archivos, PC 1 envía o compara el manifiesto de rutas relativas `(path, size, mtime, xxhash64/sha256)`. Solo se transfieren los archivos realmente nuevos o modificados y se eliminan los borrados si se solicita sync espejo.
   - Lista de exclusiones por defecto integrada: `.git/`, `.venv/`, `venv/`, `__pycache__/`, `.pytest_cache/`, `node_modules/`, `*.pt`, `*.pth`, `*.ckpt`, `*.safetensors`, `*.onnx`, `*.bin`, `datasets/`, más soporte para archivo `.remoteignore` por proyecto.
   - **Compresión selectiva:** compresión rápida (`zstd` nivel 1 o `gzip` nivel 1) aplicada **solo** a archivos de texto/código mayores a 1 KB; los archivos ya comprimidos o binarios (`.zip`, `.tar.gz`, `.npz`, `.parquet`, `.png`, `.pt`) se envían sin comprimir para no gastar CPU inútilmente.

6. **Separación Estricta entre Código y Datasets Pesados:**
   - Los datasets grandes no viven dentro de la carpeta sincronizada del proyecto. En PC 2 existe un directorio persistente dedicado (`REMOTE_DATASETS_DIR`, p. ej. `/srv/compute/datasets` en CachyOS o `D:\compute\datasets` en Windows), inyectado a cada job mediante la variable de entorno `COMPUTE_DATASETS_DIR`.
   - Así, subir un ajuste de hiperparámetros sincroniza kilobytes en milisegundos sin tocar gigabytes de datos.

7. **Scheduler Consciente de Hardware (2 Carriles):**
   - **Carril `gpu` (concurrencia máxima = 1):** garantiza que solo un entrenamiento/simulación use la RX 9070 XT a la vez, evitando OOM de VRAM y contención de ancho de banda PCIe. Los demás quedan en cola FIFO.
   - **Carril `cpu` (concurrencia configurable, p. ej. 1–2):** permite pruebas ligeras en el 5800X3D sin bloquear la cola de GPU, pudiendo inyectar opcionalmente límites de hilos (`OMP_NUM_THREADS`, `MKL_NUM_THREADS`) para no saturar los 16 hilos si hay un job GPU alimentando un `DataLoader`.

8. **Supervisión Estricta del Árbol de Procesos (Anti-Zombies):**
   - En **CachyOS (Linux):** cada job se lanza en su propio *process group* (`Setpgid: true`) y, cuando `systemd` de usuario está disponible, envuelto en un *transient scope* (`systemd-run --user --scope`). Al cancelar o expirar el timeout, se envía `SIGTERM` al grupo completo (`-pgid`) seguido de `SIGKILL` tras un periodo de gracia (p. ej. 3 s).
   - En **Windows:** cada job se asigna a un **Win32 Job Object** configurado con `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`. Cancelar o cerrar el worker termina instantáneamente al proceso padre y a todos sus workers hijos.

9. **Prioridad Degradada del Daemon:**
   - El propio proceso `compute-worker` se inicia con prioridad reducida (`nice +10` e `ionice -c 2 -n 7` en CachyOS; `BELOW_NORMAL_PRIORITY_CLASS` en Windows) para que nunca robe ciclos de CPU ni I/O a un entrenamiento activo ni al uso interactivo del PC.
   - Los procesos hijos de trabajo restauran prioridad normal al arrancar.

10. **Estado Embebido Ligero y Retención Automática de Disco:**
    - Estado persistente en un único archivo **SQLite en modo WAL** (`worker.db`), sin daemons externos de base de datos.
    - Política de retención automática configurable al finalizar cada job (p. ej. conservar los últimos 30 runs o limitar `runs/` a 20 GB), purgando artefactos antiguos de forma ordenada.

---

## 3. Arquitectura del Sistema y Flujos

### 3.1 Diagrama de Arquitectura General

```mermaid
flowchart LR
  subgraph PC1["PC 1 (Windows + RTX 3060)"]
    AG["Antigravity (Agente IA)"]
    MCP["remote-compute-mcp (Stdio, ~10 MB RAM)"]
    FS1["Proyectos Locales y Resultados"]
    AG <-->|"JSON-RPC stdio"| MCP
    MCP <-->|"Streaming 64 KB"| FS1
  end

  subgraph LAN["Red Local (Ethernet / Tailscale)"]
    HTTP["HTTP/1.1 + Bearer Token + Streaming"]
  end

  subgraph PC2["PC 2 (5800X3D + 32 GB + RX 9070 XT | CachyOS / Windows)"]
    W["compute-worker (Daemon Event-Driven, ~12 MB RAM, 0 MB VRAM)"]
    Q["Scheduler (Carril GPU=1, Carril CPU=N)"]
    DB["SQLite WAL (worker.db)"]
    WS["workspaces/ (Código sincronizado)"]
    DS["datasets/ (Persistente)"]
    RUNS["runs/ (Logs y Artefactos)"]
    JOB["Proceso Job Aislado (venv del proyecto + ROCm/CPU)"]

    W --> Q
    W <--> DB
    W -->|"Delta Sync"| WS
    Q -->|"Spawn (pgid / JobObject)"| JOB
    JOB --> WS
    JOB --> DS
    JOB -->|"stdout/stderr + outputs"| RUNS
  end

  MCP <-->|"LAN"| HTTP
  HTTP <--> W
```

### 3.2 Flujo Típico de un Experimento (Secuencia)

```mermaid
sequenceDiagram
  autonumber
  participant IA as Antigravity (PC 1)
  participant MCP as remote-compute-mcp (PC 1)
  participant W as compute-worker (PC 2)
  participant GPU as Proceso PyTorch / RX 9070 XT (PC 2)

  IA->>MCP: worker_status()
  MCP->>W: GET /v1/health
  W-->>MCP: os=cachyos, gpu=rx9070xt, vram_free=15.8GB, queue=0
  MCP-->>IA: Nodo listo en CachyOS con GPU libre

  IA->>MCP: sync_project(local_dir, project="red_neuronal")
  MCP->>W: POST /v1/projects/red_neuronal/manifest (lista local de hashes)
  W-->>MCP: needed=["train.py", "model.py"], deleted=[]
  MCP->>W: POST /v1/projects/red_neuronal/sync (stream comprimido selectivo)
  W-->>MCP: synced 2 files (14 KB) en 120 ms

  IA->>MCP: run_job(project="red_neuronal", cmd="python train.py --epochs 10", lane="gpu", require_gpu=true, wait_seconds=20)
  MCP->>W: POST /v1/jobs?wait=20
  W->>GPU: Inicia proceso en venv del proyecto (pgid/cgroup)
  Note over W,GPU: Si termina antes de 20s, responde directo; si no, devuelve job_id=running
  W-->>MCP: job_id="job_042", status="running" (o "succeeded")
  MCP-->>IA: Resumen de estado + tail de logs limpio

  IA->>MCP: get_job(job_id="job_042", log_offset=...)
  MCP->>W: GET /v1/jobs/job_042 + logs incrementales
  GPU-->>W: Exit code 0 (artefactos guardados en out/)
  W-->>MCP: status="succeeded", duration=48s, artifacts=["metrics.json", "best.pt"]

  IA->>MCP: fetch_artifacts(job_id="job_042", dest_dir="./results/job_042", include=["metrics.json"])
  MCP->>W: GET /v1/jobs/job_042/artifacts/metrics.json (stream)
  W-->>MCP: Archivo guardado en PC 1
  MCP-->>IA: Métricas descargadas y listas para análisis
```

### 3.3 ¿Por qué MCP Stdio Local en PC 1 + Worker HTTP en PC 2?
1. **Acceso directo al filesystem de PC 1:** `sync_project` y `fetch_artifacts` leen y escriben directamente en tus carpetas locales de PC 1 sin pedirle al usuario que suba archivos manualmente ni saturar el contexto del modelo con base64.
2. **Resiliencia ante PC 2 apagado o reiniciando:** si PC 2 está apagado o cambiando entre Windows y CachyOS, el servidor MCP local en PC 1 arranca igual en < 15 ms y devuelve un estado claro (`offline` / `unreachable`) sin bloquear Antigravity.
3. **Extensibilidad sin cambios en Antigravity:** en el mismo binario MCP de PC 1 se puede añadir **Wake-on-LAN** (enviar paquete mágico UDP a la MAC de PC 2) para encenderlo cuando haga falta.

### 3.4 Soporte Transparente de Dual Boot (CachyOS y Windows en PC 2)
- **Identidad de red estable:** asignar reserva DHCP en el router para la MAC de PC 2 (tanto en CachyOS como en Windows es la misma MAC física, por lo que obtiene siempre la misma IP LAN).
- **Mismo contrato y credenciales:** tanto el servicio `systemd` en CachyOS como el servicio/tarea en Windows leen la misma ruta de configuración lógica y el mismo `WORKER_TOKEN`.
- **Autodetección de perfil al iniciar el worker:**
  - En **CachyOS:** reporta `os: "linux"`, `distro: "cachyos"`, `accelerators: ["rocm", "cpu"]` (verificando existencia de `/dev/kfd` y `/dev/dri/renderD*` sin tocar VRAM).
  - En **Windows:** reporta `os: "windows"`, `accelerators: ["cpu"]` (o `"directml"` si se configura explícitamente).
- **Guardia `require_gpu`:** cuando un trabajo se lanza con `require_gpu: true` y PC 2 está arrancado en Windows sin aceleración GPU para PyTorch, el worker rechaza inmediatamente la ejecución con un mensaje claro (*"PC 2 booted in Windows without ROCm GPU accelerator; reboot to CachyOS or set require_gpu=false"*) en lugar de quemar 2 horas en CPU por accidente.
- **Almacenamiento compartido opcional:** si en PC 2 configuras una partición NTFS/exFAT compartida (o manejas workspaces separados por SO), la ruta raíz se define por variable de entorno (`WORKER_DATA_DIR`), evitando asumir rutas fijas.

---

## 4. Especificación Técnica de Componentes

### 4.1 `compute-worker` (PC 2)

#### Contrato HTTP REST `/v1/*`
Todas las rutas (excepto rechazo rápido de auth) requieren `Authorization: Bearer <WORKER_TOKEN>`.

| Método y Ruta | Propósito | Detalles de Optimización |
| :--- | :--- | :--- |
| `GET /v1/health` | Telemetría en vivo, SO activo, capacidades, cola y VRAM/RAM | Lectura directa de `sysfs` (Linux) o caché TTL 2s (Windows); respuesta JSON < 1 KB |
| `POST /v1/projects/{name}/manifest` | Comparar hashes locales vs estado en PC 2 | Recibe `{files: [{path, size, mtime, hash}]}` y devuelve solo `missing_or_changed` |
| `POST /v1/projects/{name}/sync` | Recibir archivos delta y aplicar borrados opcionales | Streaming multipart/tar-zstd por chunks de 64 KB directo a disco con escritura atómica |
| `POST /v1/jobs` | Encolar o ejecutar un trabajo (`?wait=N`) | Soporta long-poll hasta `N` segundos para evitar rondas extra de la IA en tests cortos |
| `GET /v1/jobs` | Listar trabajos recientes y cola actual | Paginado (`limit`, `status`), leyendo índices en SQLite WAL |
| `GET /v1/jobs/{id}` | Estado detallado de un job, exit code, duración y métricas de salida | O(1) por clave primaria |
| `GET /v1/jobs/{id}/logs` | Obtener logs incrementales (`?offset=X&limit=Y` o `?tail=N`) | Usa `Seek` en `run.log` o ring buffer de 64 KB sin cargar todo el archivo |
| `POST /v1/jobs/{id}/cancel` | Abortar proceso en ejecución o sacar de cola | Señal al grupo de procesos / Win32 Job Object |
| `GET /v1/jobs/{id}/artifacts` | Listar archivos generados en `runs/{id}/artifacts/` | Metadatos `(relpath, size, hash)` |
| `GET /v1/jobs/{id}/artifacts/{path}` | Descargar archivo específico en streaming | Soporte `Range` HTTP para reanudación de checkpoints grandes |
| `DELETE /v1/jobs/{id}` | Limpiar manualmente un run y liberar disco | Borra directorio en `runs/` y marca registro |

#### Esquema Mínimo de Base de Datos (SQLite WAL)
Tres tablas simples para mantener estado persistente con menos de 1 MB de sobrecarga:
- `projects(name TEXT PRIMARY KEY, root_path TEXT, python_bin TEXT, updated_at INTEGER)`
- `jobs(id TEXT PRIMARY KEY, project TEXT, command TEXT, lane TEXT, require_gpu INTEGER, status TEXT, exit_code INTEGER, created_at INTEGER, started_at INTEGER, finished_at INTEGER, log_bytes INTEGER, error TEXT)`
- `artifacts(job_id TEXT, rel_path TEXT, size_bytes INTEGER, sha256 TEXT, PRIMARY KEY (job_id, rel_path))`

#### Estructura de Directorios en PC 2
```text
<WORKER_DATA_DIR>/
├── worker.db                  # SQLite WAL (estado de proyectos, jobs y artefactos)
├── workspaces/
│   └── <project_name>/        # Código sincronizado desde PC 1
├── datasets/                  # Datasets pesados persistentes (expuesto vía COMPUTE_DATASETS_DIR)
└── runs/
    └── <job_id>/
        ├── run.log            # stdout + stderr combinado
        └── artifacts/         # Carpeta dedicada (COMPUTE_ARTIFACTS_DIR) para outputs limpiamente separados
```

#### Gestión de Entornos por Proyecto (Desacoplamiento Total)
- El worker **no** gestiona paquetes Python ni instala dependencias de ML dentro de sí mismo.
- Cada proyecto puede registrar su intérprete (p. ej. `.venv/bin/python` en CachyOS o `.venv\Scripts\python.exe` en Windows) o definir un archivo `compute.toml` / parámetro `python_env` para usar el entorno virtual propio del proyecto en PC 2.
- Variables de entorno inyectadas automáticamente a cada job:
  - `COMPUTE_JOB_ID`
  - `COMPUTE_ARTIFACTS_DIR` (donde el script puede guardar gráficas, CSVs o checkpoints para descarga fácil)
  - `COMPUTE_DATASETS_DIR` (ruta local rápida en PC 2 a los datasets compartidos)

---

### 4.2 `remote-compute-mcp` (PC 1)

#### Registro en Antigravity (`~/.gemini/config/mcp_config.json`)
Según la especificación de Antigravity, se registra como servidor MCP con transporte `stdio`:

```json
{
  "mcpServers": {
    "remote-compute": {
      "command": "<PATH_TO_RUBICON>\\bin\\remote-compute-mcp.exe",
      "args": [],
      "env": {
        "WORKER_URL": "http://192.168.1.50:8765",
        "WORKER_TOKEN": "REEMPLAZAR_CON_TOKEN_256_BITS",
        "WORKER_MAC": "AA:BB:CC:DD:EE:FF"
      }
    }
  }
}
```

#### Herramientas MCP Expuestas a la IA (8 Tools)

| Tool MCP | Parámetros Principales | Comportamiento y Ahorro de Recursos/Tokens |
| :--- | :--- | :--- |
| `worker_status` | *(ninguno)* | Verifica si PC 2 responde, SO activo (`cachyos`/`windows`), disponibilidad de RX 9070 XT, VRAM libre, RAM libre y jobs en cola. |
| `sync_project` | `local_path`, `project_name`, `delete_extra=false` | Escanea `local_path` respetando exclusiones + `.remoteignore`, calcula hashes en streaming, envía manifiesto y sube solo archivos modificados. |
| `run_job` | `project_name`, `command`, `lane="gpu"`, `require_gpu=true`, `timeout_sec=3600`, `wait_seconds=15`, `env={}` | Lanza el trabajo. Si termina dentro de `wait_seconds`, devuelve resultado completo en **1 sola llamada**; si sigue corriendo, devuelve `job_id` y estado `running`. |
| `get_job` | `job_id`, `log_offset=0`, `tail_lines=80` | Consulta estado actual y devuelve solo líneas nuevas o las últimas `tail_lines` líneas limpias. |
| `list_jobs` | `status="all"`, `limit=10` | Lista jobs recientes y cola pendiente. |
| `cancel_job` | `job_id` | Cancela job en cola o mata el árbol de procesos completo de un job activo. |
| `list_artifacts` | `job_id` | Lista archivos en `COMPUTE_ARTIFACTS_DIR` con tamaño para que la IA decida qué descargar sin traer pesos gigantes por error. |
| `fetch_artifacts` | `job_id`, `dest_dir`, `patterns=["*"]`, `max_file_mb=500` | Descarga en streaming a `dest_dir` en PC 1 solo los archivos solicitados (p. ej. `["*.json", "*.png"]`). |

#### Optimización de Contexto y Tokens para la IA
- **Limpieza automática de logs:** antes de devolver logs al modelo MCP, `remote-compute-mcp` elimina códigos de escape ANSI (colores) y colapsa actualizaciones en línea por retorno de carro (`\r`, típicas de barras `tqdm` o Keras/PyTorch), evitando inundar la ventana de contexto del modelo con miles de líneas repetidas de progreso.
- **Lectura incremental por `log_offset`:** permite seguir entrenamientos largos leyendo únicamente lo generado desde la última consulta.

---

## 5. Seguridad y Red

1. **Superficie de red mínima:** el worker escucha exclusivamente en la IP de la LAN local o interfaz Tailscale (ej. `--bind 192.168.1.50:8765`), nunca expuesto a Internet ni con redirección de puertos en el router. Firewall de Windows y `ufw`/`nftables` en CachyOS limitados a la IP de PC 1 o subred LAN.
2. **Autenticación criptográfica:** todas las peticiones exigen header `Authorization: Bearer <token>` de 256 bits aleatorios, validado con comparación en tiempo constante (`subtle.ConstantTimeCompare` en Go / `hmac.compare_digest` en Python).
3. **Prevención de Path Traversal:** todas las rutas recibidas en `sync` y `artifacts` se normalizan y verifican estrictamente para garantizar que permanecen dentro de `workspaces/<project>/` o `runs/<job_id>/artifacts/` (rechazando `..`, enlaces simbólicos que apunten fuera del root y rutas absolutas).
4. **Límites defensivos y auditoría:**
   - Timeout obligatorio por defecto en cada job (ej. 3600 s configurable) para evitar entrenamientos infinitos olvidados.
   - Límite configurable de tamaño máximo por petición de sync y tamaño máximo de `run.log`.
   - Registro en SQLite de todo comando ejecutado con marca temporal y origen.
5. **Cifrado opcional en tránsito:** en LAN doméstica privada HTTP plano minimiza latencia/CPU de cifrado; si se accede fuera de casa o en redes compartidas, usar **Tailscale** (cifrado WireGuard a nivel de kernel con sobrecarga mínima) o TLS local con certificado autofirmado fijado por fingerprint en `remote-compute-mcp`.

---

## 6. Consideraciones Específicas para RX 9070 XT en CachyOS (PyTorch + ROCm)

1. **Verificación previa del entorno GPU en PC 2 (CachyOS):**
   - El usuario que corre `compute-worker` debe pertenecer a los grupos `video` y `render` para acceder a `/dev/kfd` y `/dev/dri/renderD*`.
   - Verificar que `rocminfo` detecta la RX 9070 XT (arquitectura GFX12 / RDNA 4) y que el `.venv` del proyecto en PC 2 tiene instalado el wheel de **PyTorch para ROCm** compatible con RDNA 4.
   - Si alguna librería requiere variable de entorno específica de ROCm (p. ej. `HSA_OVERRIDE_GFX_VERSION` si la versión de PyTorch aún no reconoce oficialmente el ID GFX exacto), puede configurarse de forma declarativa en el perfil del proyecto en PC 2 sin tocar el código del modelo.

2. **Portabilidad del código PyTorch entre RTX 3060 (PC 1) y RX 9070 XT (PC 2):**
   - En PyTorch bajo ROCm, la API HIP se expone bajo el mismo namespace `torch.cuda`. Por tanto, código estándar como:
     ```python
     device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
     ```
     funciona idénticamente tanto en la **RTX 3060** (PC 1) como en la **RX 9070 XT** (PC 2).
   - **Precauciones de compatibilidad:** librerías con kernels exclusivos de NVIDIA CUDA (ej. extensiones compiladas manualmente con `nvcc`, versiones antiguas de `bitsandbytes` o `flash-attn` sin build ROCm) fallarán en AMD. El propio código del proyecto debe evitar dependencias cerradas a CUDA o proveer fallback estándar de PyTorch (`F.scaled_dot_product_attention`, `torch.amp.autocast("cuda", dtype=torch.bfloat16)`).

---

## 7. Estructura de Archivos del Proyecto Propuesto

Ubicación propuesta: `<PATH_TO_RUBICON>`

```text
remote-compute-mcp/
├── PLAN.md                          # Este documento de arquitectura y plan
├── go.mod / go.sum                  # (Si se elige Go) Dependencias mínimas (SQLite puro/driver, zstd, mcp)
├── cmd/
│   ├── compute-worker/
│   │   └── main.go                  # Entrypoint del daemon en PC 2
│   └── remote-compute-mcp/
│       └── main.go                  # Entrypoint del servidor MCP stdio en PC 1
├── internal/
│   ├── protocol/                    # Tipos compartidos JSON del contrato HTTP /v1/*
│   ├── auth/                        # Validación Bearer constant-time y utilidades de seguridad
│   ├── telemetry/                   # Lectura sysfs Linux (ROCm) + fallback Windows bajo demanda
│   ├── runner/                      # Scheduler GPU=1 / CPU=N + Process Groups / Win32 Job Objects
│   ├── syncer/                      # Delta sync, exclusiones, .remoteignore, streaming y compresión
│   ├── store/                       # Persistencia SQLite WAL + retención automática
│   └── mcpserver/                   # Definición de las 8 herramientas MCP + limpieza ANSI/tqdm
├── deploy/
│   ├── cachyos/
│   │   ├── compute-worker.service   # Unit systemd --user con Nice=10 e IOSchedulingClass=best-effort
│   │   └── setup-cachyos.sh         # Script de instalación rápida en CachyOS
│   └── windows/
│       └── setup-windows.ps1        # Registro opcional como tarea programada / servicio en Windows
└── tests/
    ├── e2e_loopback_test.go         # Prueba completa MCP -> Worker en localhost
    └── bench_resources.ps1          # Medición de RAM RSS, CPU y fugas de procesos
```

---

## 8. Hoja de Ruta de Implementación y Criterios de Verificación

### Fase 0: Preparación del Entorno y Toolchain
- Instalar Go en PC 1 (`winget install GoLang.Go`) si se confirma la Opción A.
- Verificar conectividad LAN entre PC 1 y PC 2, reserva de IP en router, y estado de ROCm + PyTorch en CachyOS en PC 2.
- Generar token secreto de 256 bits.

### Fase 1: Núcleo del `compute-worker` (PC 2)
- Implementar servidor HTTP `/v1/*` con autenticación Bearer, protección anti path-traversal y SQLite WAL.
- Implementar `telemetry` (lectura `sysfs` en Linux sin subprocesos + Windows bajo demanda con caché TTL).
- Implementar `runner` con carril `gpu=1`, carril `cpu`, redirección de logs a disco + ring buffer de 64 KB, y terminación completa de árbol de procesos (`Setpgid`/cgroups en Linux, Job Objects en Windows).
- **Criterio de verificación Fase 1:** pruebas unitarias de scheduler, cancelación de árbol de procesos hijos y verificación de path-traversal.

### Fase 2: Motor de Delta Sync y Artefactos
- Implementar manifiesto incremental (`size`, `mtime`, hash), soporte `.remoteignore`, exclusiones por defecto y compresión selectiva por streaming (64 KB).
- Implementar endpoints de listado y descarga de artefactos con soporte `Range` y política de retención automática en `runs/`.
- **Criterio de verificación Fase 2:** sincronizar un proyecto de prueba con > 1,000 archivos (incluyendo carpeta `.venv` ignorada), editar 1 archivo y medir tiempo de re-sync (< 1 s) y RAM pico (< 45 MB).

### Fase 3: Servidor `remote-compute-mcp` (PC 1)
- Implementar las 8 herramientas MCP sobre `stdio`, long-poll en `run_job`, limpieza de secuencias ANSI/`\r` y cliente HTTP streaming.
- Registrar en `~/.gemini/config/mcp_config.json` y validar descubrimiento de herramientas en Antigravity.
- **Criterio de verificación Fase 3:** prueba E2E en loopback en PC 1 simulando `sync_project` -> `run_job` -> `get_job` -> `cancel_job` -> `fetch_artifacts`.

### Fase 4: Despliegue en PC 2 (Dual Boot) y Benchmarks Reales
- Compilar binarios estáticos (`compute-worker` para Linux amd64 y `.exe` para Windows) y desplegar en PC 2.
- Configurar unidad `systemd --user` en CachyOS (`Nice=10`) y arranque opcional en Windows.
- Opcional: integrar envío de paquete mágico **Wake-on-LAN** en `worker_status` / tool dedicada si PC 2 está apagado.
- **Criterio de verificación Fase 4 (Aceptación Final):**
  1. Medir **RAM RSS en reposo** del worker en CachyOS (`ps -o rss=`) y en Windows, verificando `< 15 MB` (Go) o `< 35 MB` (Python).
  2. Medir **CPU en reposo** durante 60 s (`≈ 0.00 %`).
  3. Verificar **`mem_info_vram_used`** antes y después de conectar el worker: **0 MB consumidos por el worker**.
  4. Lanzar un entrenamiento PyTorch multi-worker (`DataLoader(num_workers=4)`), ejecutar `cancel_job` a mitad del epoch y confirmar que **0 procesos huérfanos** quedan vivos y la VRAM vuelve a su nivel base inmediatamente.
  5. Ejecutar una prueba real de tu red neuronal en la RX 9070 XT desde Antigravity en PC 1 y recuperar las métricas en PC 1.

---

## 9. Decisiones Abiertas antes de Iniciar la Fase 1

Antes de escribir la primera línea de código, conviene confirmar 3 puntos:

1. **Stack de implementación (`Go` vs `Python 3.12 stdlib`):**
   - ¿Instalamos **Go** en PC 1 para obtener binarios estáticos de ~10–14 MB de RAM sin dependencias en ninguno de los dos PCs *(recomendado)*, o prefieres empezar con **Python 3.12** para no instalar ningún compilador nuevo?
2. **Wake-on-LAN (WoL):**
   - ¿Quieres incluir encendido remoto por Wake-on-LAN desde la Fase 1 o dejarlo como mejora en la Fase 4?
3. **Revisión del proyecto de red neuronal actual:**
   - ¿Quieres indicarme la ruta de tu proyecto de red neuronal en este PC (o cuando lo localices) para adaptar las exclusiones, el manejo de datasets y el comando de entorno virtual directamente a tu flujo real?
