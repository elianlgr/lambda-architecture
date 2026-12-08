# Arquitectura inicial de `lambda-architecture` (antes del cambio)

**Commit evaluado:** `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (rama base `master`, rama de trabajo `laboratorio-llm`)  
**Fecha de inspección:** 2026-12-07  
**Tipo de evidencia:** Inspección estática completa del código fuente y configuración (`docker-compose.yml`, `.env.example`, `README.md`), más verificación local de lectura del dataset MIT-BIH (`data/raw/100`) y del archivo histórico `data/datalake/2026-11-05/raw_ecg.jsonl`.

> **Nota sobre separación de hechos y pendientes:** Esta documentación describe únicamente la arquitectura **existente** en el commit `a2ca335`. Los servicios definidos en `docker-compose.yml` están confirmados en configuración, pero **no estuvieron en ejecución** durante la inspección porque Docker no está disponible en el equipo actual (puertos `9092`, `5432`, `5001`, `8000` y `3000` cerrados).

---

## 1. Propósito del sistema y mapa de archivos clave

El proyecto implementa una **Arquitectura Lambda** educativa para el dominio *Medical IoT*: ingesta telemetría de señales ECG (dataset clínico MIT-BIH), bifurca el flujo hacia una **Speed Layer** (detección de anomalías en tiempo real con *Isolation Forest* gestionado en MLflow) y una **Batch Layer** (almacenamiento inmutable JSONL en Data Lake + agregación diaria con Pandas), y expone ambas vistas en la **Serving Layer** (PostgreSQL + API REST FastAPI y consultas en Grafana).

| Ruta | Rol observado |
|---|---|
| `data_sources/sensor_simulador.py` | Fuente de datos: lee `data/raw/100` con `wfdb` y publica JSON en Kafka (`ecg_raw`). |
| `streaming/raw_to_datalake.py` | Ingestor Batch: consume Kafka (`earliest`, grupo `datalake-group`) y escribe append-only en `data/datalake/<fecha>/raw_ecg.jsonl`. |
| `batch/train_model.py` | Entrenamiento offline: lee `data/raw/100`, entrena `IsolationForest` (ventana de 100) y registra `model_ecg` en MLflow. |
| `streaming/anomaly_detector.py` | Speed Layer: descarga `model_ecg` de MLflow, consume Kafka (`latest`), evalúa ventana deslizante de 100 muestras por paciente y guarda resultados en PostgreSQL (`cardiac_anomalies`). |
| `batch/scheduler.py` | Orquestador periódico: lanza `batch/batch_daily_processor.py` como subproceso cada 60 segundos. |
| `batch/batch_daily_processor.py` | Procesamiento Batch: lee `raw_ecg.jsonl` del día, agrega por `patient_id` (`count`, `mean`, `max`, `min`) y hace upsert en PostgreSQL (`vitals_daily_batch`). |
| `serving/query_api.py` | Serving Layer HTTP (FastAPI/Uvicorn en `:8000`): expone `/`, `/realtime`, `/batch`, `/summary` y `/unified/{patient_id}`. |
| `main_launcher.py` | GUI de control en Tkinter: inicia/detiene scripts como subprocesos, monitorea puertos TCP y parsea stdout para contadores. |
| `clean_project.py` | Herramienta CLI de reinicio de datos (Data Lake, tablas PostgreSQL, MLflow, tópicos Kafka y cachés; protege `data/raw/`). |
| `docker-compose.yml` | Definición de contenedores de infraestructura (`zookeeper`, `kafka`, `init-kafka`, `postgres`, `grafana`, `mlflow`). |

---

## 2. Vista estática (componentes, almacenes y dependencias)

```mermaid
flowchart LR
  RAW[("MIT-BIH Dataset\ndata/raw/100")]
  SIM["data_sources/sensor_simulador.py\nrun_sensor"]
  TRAIN["batch/train_model.py\ntrain"]
  KAFKA[("Apache Kafka\ntópico ecg_raw")]
  MLFLOW[("MLflow Registry\nmodelo model_ecg")]
  INGEST["streaming/raw_to_datalake.py\nrun_datalake_ingestion"]
  LAKE[("Data Lake JSONL\ndata/datalake/YYYY-MM-DD/raw_ecg.jsonl")]
  SPEED["streaming/anomaly_detector.py\nrun_anomaly_detector"]
  SCHED["batch/scheduler.py\niniciar_scheduler"]
  BATCH["batch/batch_daily_processor.py\nrun_batch_processor"]
  PG[("PostgreSQL\ncardiac_anomalies / vitals_daily_batch")]
  API["serving/query_api.py\nFastAPI app"]
  GRAF["Grafana\nDashboards SQL"]
  GUI["main_launcher.py\nLambdaCommandCenter"]

  RAW -->|"wfdb.rdrecord canal 0"| SIM
  RAW -->|"wfdb.rdrecord canal 0"| TRAIN
  TRAIN -->|"mlflow.sklearn.log_model"| MLFLOW
  SIM -->|"KafkaProducer.send JSON"| KAFKA
  KAFKA -->|"KafkaConsumer earliest"| INGEST
  INGEST -->|"append JSONL"| LAKE
  KAFKA -->|"KafkaConsumer latest"| SPEED
  MLFLOW -->|"mlflow.sklearn.load_model"| SPEED
  SPEED -->|"INSERT cardiac_anomalies"| PG
  SCHED -->|"subprocess.run cada 60s"| BATCH
  LAKE -->|"lectura JSONL + Pandas"| BATCH
  BATCH -->|"UPSERT vitals_daily_batch"| PG
  PG -->|"SELECT SQL psycopg2"| API
  PG -->|"Consultas SQL (README)"| GRAF
  GUI -.->|"subprocess.Popen + parseo stdout"| SIM
  GUI -.->|"subprocess.Popen + parseo stdout"| SPEED
  GUI -.->|"subprocess.Popen"| INGEST
  GUI -.->|"subprocess.Popen"| SCHED
  GUI -.->|"subprocess.Popen"| API
  GUI -.->|"subprocess.Popen"| TRAIN
```

**Descripción textual del diagrama:** Los procesos de aplicación en Python están desacoplados en cuatro zonas: origen y entrenamiento (`sensor_simulador.py`, `train_model.py`), ingesta/tiempo real (`raw_to_datalake.py`, `anomaly_detector.py`), procesamiento batch (`scheduler.py`, `batch_daily_processor.py`) y consulta (`query_api.py`), con `main_launcher.py` como orquestador opcional en el escritorio. La comunicación entre origen y consumidores ocurre exclusivamente mediante el tópico `ecg_raw` en Kafka; el modelo se transfiere mediante el registro `model_ecg` de MLflow; y la fusión de vistas se consolida en PostgreSQL (`cardiac_anomalies` + `vitals_daily_batch`), consultado por FastAPI y Grafana.

### Tabla de elementos y contratos verificados

| Elemento | Responsabilidad | Archivo / símbolo | Entrada | Salida |
|---|---|---|---|---|
| Simulador de sensor | Emitir flujo continuo de muestras ECG en JSON | `data_sources/sensor_simulador.py::run_sensor` | `data/raw/100` (WFDB) | Mensajes JSON `{patient_id, ecg_value, timestamp}` al tópico `ecg_raw` + logs stdout |
| Entrenador de modelo | Entrenar `IsolationForest` en ventanas de 100 muestras | `batch/train_model.py::train` | `data/raw/100` (WFDB) | Modelo `model_ecg` en MLflow (`http://localhost:5001`) |
| Ingestor Data Lake | Persistir eventos crudos sin pérdida (`earliest`) | `streaming/raw_to_datalake.py::run_datalake_ingestion` | Tópico Kafka `ecg_raw` (grupo `datalake-group`) | Líneas JSON en `data/datalake/<YYYY-MM-DD>/raw_ecg.jsonl` |
| Detector Speed Layer | Inferir anomalías por paciente con ventana de 100 | `streaming/anomaly_detector.py::run_anomaly_detector` | Tópico `ecg_raw` (`latest`) + modelo `model_ecg` de MLflow | Filas en `cardiac_anomalies` (PostgreSQL) + alertas stdout |
| Orquestador Batch | Disparar periódicamente el procesamiento batch | `batch/scheduler.py::iniciar_scheduler` | Temporizador (`INTERVALO_SEGUNDOS = 60`) | Subproceso `batch/batch_daily_processor.py` |
| Procesador Batch diario | Calcular agregaciones diarias exactas por paciente | `batch/batch_daily_processor.py::run_batch_processor` | `data/datalake/<fecha>/raw_ecg.jsonl` | Upsert en `vitals_daily_batch` (PostgreSQL) |
| Query API (Serving) | Exponer vistas `/realtime`, `/batch`, `/summary` y `/unified/{patient_id}` | `serving/query_api.py::app` (`get_unified_view`, etc.) | Peticiones HTTP + tablas PostgreSQL | Respuestas JSON HTTP en puerto `8000` |
| Launcher GUI | Iniciar/detener scripts, verificar puertos TCP y mostrar contadores | `main_launcher.py::LambdaCommandCenter` | Acciones del usuario, sockets TCP y stdout de subprocesos | Control de procesos y lectura visual en Tkinter |

---

## 3. Vista física (entornos de ejecución y despliegue)

```mermaid
flowchart TB
  subgraph HOST["Anfitrión local confirmado: Windows 11 10.0.26300 (AMD64) · Python 3.12.10 (venv)"]
    GUI["main_launcher.py (Tkinter)"]
    SIM["sensor_simulador.py"]
    TRAIN["train_model.py"]
    INGEST["raw_to_datalake.py"]
    SPEED["anomaly_detector.py"]
    SCHED["scheduler.py -> batch_daily_processor.py"]
    API["serving/query_api.py (Uvicorn 0.0.0.0:8000)"]
    FS[("Sistema de archivos local\ndata/raw/100 · data/datalake/\nbatch/mlruns · batch/mlflow.db")]
  end

  subgraph DOCKER["Stack Docker Compose definido en docker-compose.yml (PENDIENTE: Docker no instalado en este equipo)"]
    ZK["zookeeper (cp-zookeeper:7.4.0)\n:2181 interno"]
    KF["kafka (cp-kafka:7.4.0)\n:9092 host / :29092 interno"]
    INIT["init-kafka (one-shot)\ncrea ecg_raw y vital_signs"]
    PG[("postgres (postgres:15)\n:5432 -> ./data/postgres")]
    MLF["mlflow (mlflow:latest)\n:5001 -> :5000"]
    GRF["grafana (grafana:10.0.0)\n:3000"]
  end

  SIM -->|"TCP localhost:9092"| KF
  INGEST -->|"TCP localhost:9092"| KF
  SPEED -->|"TCP localhost:9092"| KF
  KF -->|"TCP zookeeper:2181"| ZK
  INIT -->|"TCP kafka:29092"| KF
  TRAIN -->|"HTTP localhost:5001"| MLF
  SPEED -->|"HTTP localhost:5001"| MLF
  SPEED -->|"TCP localhost:5432"| PG
  SCHED -->|"TCP localhost:5432"| PG
  API -->|"TCP localhost:5432"| PG
  GRF -->|"TCP postgres:5432"| PG
  SIM --- FS
  INGEST --- FS
  SCHED --- FS
  MLF -.->|"Bind mounts ./batch/mlruns y mlflow.db"| FS
```

**Estado físico confirmado:**
- **Anfitrión local (confirmado):** Windows 11 Home Single Language `10.0.26300` (64 bits), AMD Ryzen 7 5700U, PowerShell `5.1.26100.9818`, `venv\Scripts\python.exe` (`3.12.10`). Los archivos locales `data/raw/100.*`, `data/datalake/2026-11-05/raw_ecg.jsonl` (362,441 líneas) y `batch/mlflow.db` existen en disco.
- **Docker Compose (solo confirmado por configuración, NO ejecutado):** `docker` no está presente en `PATH` ni en `C:\Program Files\Docker\Docker\`, y los puertos `9092`, `5432`, `5001`, `8000`, `3000` respondieron cerrados (`TimeoutError`).

---

## 4. Vista dinámica (recorrido de una muestra ECG hasta la consulta)

```mermaid
sequenceDiagram
  participant RAW as "MIT-BIH data/raw/100"
  participant SIM as "sensor_simulador.py"
  participant KF as "Kafka (ecg_raw)"
  participant DL as "raw_to_datalake.py"
  participant SP as "anomaly_detector.py"
  participant BT as "batch_daily_processor.py"
  participant PG as "PostgreSQL"
  participant API as "query_api.py"

  SIM->>RAW: wfdb.rdrecord("data/raw/100")
  RAW-->>SIM: señal canal 0 (650,000 muestras)
  loop Bucle infinito cada 0.01s
    SIM->>KF: send("ecg_raw", {patient_id, ecg_value, timestamp})
  end
  par Rama Batch (Inmutable)
    KF->>DL: consume(earliest, group="datalake-group")
    DL->>DL: append en data/datalake/YYYY-MM-DD/raw_ecg.jsonl
    Note over BT: Disparado cada 60s por batch/scheduler.py
    BT->>PG: UPSERT en vitals_daily_batch (count, mean, max, min)
  and Rama Speed (Tiempo real)
    KF->>SP: consume(latest)
    SP->>SP: acumula ventana deslizante (100 muestras) y ejecuta model.predict()
    SP->>PG: INSERT en cardiac_anomalies (is_anomaly)
  end
  Note over API: Consulta cliente GET /unified/{patient_id}
  API->>PG: SELECT vitals_daily_batch (últimos 7 días)
  API->>PG: SELECT cardiac_anomalies (hoy, is_anomaly=true, límite 20)
  PG-->>API: resultados batch + alertas speed
```

**Evidencia:** recorrido trazado línea por línea en `sensor_simulador.py` (líneas 46–75), `raw_to_datalake.py` (líneas 32–58), `anomaly_detector.py` (líneas 149–190), `scheduler.py` (líneas 21–61), `batch_daily_processor.py` (líneas 29–87) y `query_api.py` (líneas 120–175).  
**Pendiente:** no se midió latencia de extremo a extremo en ejecución viva porque el stack Docker no está levantado en este equipo.

---

## 5. Preguntas abiertas sobre comportamientos no comprobables solo con lectura

1. **¿Qué ocurre en `GET /unified/{patient_id}` si la tabla `vitals_daily_batch` o `cardiac_anomalies` todavía no existe porque el batch o el detector nunca se ejecutaron?**
   - *Por inspección:* a diferencia de `get_batch_view()` y `get_summary()`, `get_unified_view()` (líneas 138–172 de `serving/query_api.py`) no separa el manejo de errores por tabla; si falta `vitals_daily_batch`, cae al `except Exception` general y devuelve HTTP `200` con `{"status": "error", "detail": ...}` omitiendo también las alertas de Speed Layer.
   - *Cómo comprobarlo:* ejecutando `get_unified_view` contra una base PostgreSQL vacía o simulando una excepción SQL en la primera consulta.
2. **¿Cómo se comporta `sensor_simulador.py` bajo entrega fallida de Kafka (broker interrumpido a mitad de transmisión)?**
   - *Por inspección:* `producer.send(TOPIC_NAME, payload)` (línea 66) es asíncrono y su `RecordMetadata` / `FutureRecordMetadata` no se verifica ni se invoca `flush()`/`close()`, por lo que `sample_count` incrementa aunque el envío falle o quede pendiente en buffer.
   - *Cómo comprobarlo:* inyectando un productor doble (*fake producer*) que devuelva futuros con éxito y con excepción, o deteniendo Kafka durante un envío controlado.
