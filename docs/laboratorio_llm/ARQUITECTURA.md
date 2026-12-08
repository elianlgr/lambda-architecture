# Arquitectura final de `lambda-architecture` (después del cambio · Reto A)

**Commit inicial (antes del cambio):** `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (rama `master`)  
**Commit de implementación y pruebas (versión final de código):** `bfa89057291f79887e7d5145a6c3970a72a48543` (rama `laboratorio-llm`)  
**Fecha de actualización:** 2026-12-07  
**Tipo de evidencia:** Inspección completa del código y configuración, ejecución real de 14 pruebas `unittest` (`tests/test_sensor_simulador.py`), lectura real del dataset MIT-BIH (`data/raw/100`) y pruebas CLI reales en Windows 11. Los servicios Docker (`docker-compose.yml`) siguen marcados como `NO PROBADO / PENDIENTE` porque Docker no está instalado en este equipo.

---

## 1. Propósito del sistema y mapa de archivos clave

El sistema implementa una **Arquitectura Lambda** educativa (*Medical IoT*) para señales ECG (dataset MIT-BIH), manteniendo separadas la **capa de origen**, la **Speed Layer** (detección en tiempo real con *Isolation Forest* desde MLflow), la **Batch Layer** (Data Lake JSONL inmutable + agregación diaria en Pandas) y la **Serving Layer** (PostgreSQL + FastAPI + Grafana).

| Ruta | Rol observado | Estado en esta iteración |
|---|---|---|
| `data_sources/sensor_simulador.py` | Fuente de datos: lee `data/raw/100` con `wfdb` y publica JSON en Kafka (`ecg_raw` o `--topic`), ahora parametrizable por CLI y con envío acotado verificable. | **Modificado (Reto A)** |
| `tests/test_sensor_simulador.py` | Suite automatizada `unittest` (14 pruebas) para validar CLI, límites, conteo de entregas, liberación de recursos y compatibilidad con `main_launcher.py`. | **Agregado (Reto A)** |
| `streaming/raw_to_datalake.py` | Ingestor Batch: consume Kafka (`earliest`, grupo `datalake-group`) y escribe append-only en `data/datalake/<fecha>/raw_ecg.jsonl`. | Sin cambios |
| `batch/train_model.py` | Entrenamiento offline: entrena `IsolationForest` (ventana de 100) y registra `model_ecg` en MLflow. | Sin cambios |
| `streaming/anomaly_detector.py` | Speed Layer: descarga `model_ecg`, evalúa ventana deslizante de 100 muestras por paciente e inserta en `cardiac_anomalies`. | Sin cambios |
| `batch/scheduler.py` | Orquestador periódico: lanza `batch/batch_daily_processor.py` cada 60 segundos. | Sin cambios |
| `batch/batch_daily_processor.py` | Procesador Batch: lee `raw_ecg.jsonl` del día, agrega por `patient_id` y hace upsert en `vitals_daily_batch`. | Sin cambios |
| `serving/query_api.py` | Serving Layer HTTP (FastAPI/Uvicorn en `:8000`): `/`, `/realtime`, `/batch`, `/summary` y `/unified/{patient_id}`. | Sin cambios |
| `main_launcher.py` | GUI de control en Tkinter: inicia/detiene subprocesos, monitorea puertos TCP y parsea stdout. | Sin cambios (contrato preservado) |
| `clean_project.py` | Reset CLI de datos de desarrollo; protege `data/raw/`. | Sin cambios |
| `docker-compose.yml` | Definición de contenedores (`zookeeper`, `kafka`, `init-kafka`, `postgres`, `grafana`, `mlflow`). | Sin cambios |

---

## 2. Vista estática final (componentes, almacenes y dependencias)

```mermaid
flowchart LR
  CLI["Usuario / CLI\n--patient-id, --max-samples,\n--interval-seconds, --topic"]
  TESTS["tests/test_sensor_simulador.py\n14 pruebas unittest + FakeProducer"]
  RAW[("MIT-BIH Dataset\ndata/raw/100")]
  SIM["data_sources/sensor_simulador.py\nparse_args / validate_config /\nresolve_record_path / run_sensor"]
  TRAIN["batch/train_model.py\ntrain"]
  KAFKA[("Apache Kafka\ntópico ecg_raw / configurable")]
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

  CLI -->|"argv CLI"| SIM
  TESTS -.->|"pruebas unitarias + FakeProducer"| SIM
  RAW -->|"wfdb.rdrecord vía resolve_record_path"| SIM
  RAW -->|"wfdb.rdrecord canal 0"| TRAIN
  TRAIN -->|"mlflow.sklearn.log_model"| MLFLOW
  SIM -->|"KafkaProducer.send + future.get + flush/close"| KAFKA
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
  GUI -.->|"subprocess.Popen sin args + parseo stdout"| SIM
  GUI -.->|"subprocess.Popen + parseo stdout"| SPEED
  GUI -.->|"subprocess.Popen"| INGEST
  GUI -.->|"subprocess.Popen"| SCHED
  GUI -.->|"subprocess.Popen"| API
  GUI -.->|"subprocess.Popen"| TRAIN
```

**Cambio respecto a la versión inicial:** únicamente se estructuró internamente `data_sources/sensor_simulador.py` (añadiendo interfaz CLI validada, `resolve_record_path`, verificación de confirmación por envío y cierre de recursos) y se agregó `tests/test_sensor_simulador.py`. Ninguna responsabilidad ni conexión entre Speed Layer, Batch Layer y Serving Layer fue alterada.

### Tabla de elementos de la versión final

| Elemento | Responsabilidad | Archivo / símbolo | Entrada | Salida | Cambio |
|---|---|---|---|---|---|
| Simulador de sensor | Emitir flujo ECG continuo o acotado, validar CLI, contar intentadas/confirmadas/fallidas y cerrar productor | `data_sources/sensor_simulador.py` (`parse_args`, `validate_config`, `resolve_record_path`, `load_signals`, `run_sensor`, `main`) | Argumentos CLI + `data/raw/100` (WFDB) + `.env` | Mensajes JSON `{patient_id, ecg_value, timestamp}` en tópico Kafka + logs stdout + diccionario resumen / código de salida | **Modificado** |
| Suite de pruebas del simulador | Verificar parseo, validación, límites, fallos de entrega/cierre, resolución fuera de raíz y contrato con `main_launcher.py` | `tests/test_sensor_simulador.py::TestSensorSimulador` | `data/raw/100`, señales sintéticas y `FakeProducer` | Resultado `unittest` (14/14 OK) | **Agregado** |
| Entrenador de modelo | Entrenar `IsolationForest` en ventanas de 100 | `batch/train_model.py::train` | `data/raw/100` | Modelo `model_ecg` en MLflow | Sin cambios |
| Ingestor Data Lake | Persistir eventos crudos (`earliest`) | `streaming/raw_to_datalake.py::run_datalake_ingestion` | Tópico `ecg_raw` | `data/datalake/<YYYY-MM-DD>/raw_ecg.jsonl` | Sin cambios |
| Detector Speed Layer | Inferir anomalías en ventana de 100 por paciente | `streaming/anomaly_detector.py::run_anomaly_detector` | Tópico `ecg_raw` + `model_ecg` | Filas en `cardiac_anomalies` + alertas stdout | Sin cambios |
| Orquestador y procesador Batch | Agregar métricas diarias por paciente cada 60 s | `batch/scheduler.py`, `batch/batch_daily_processor.py` | `raw_ecg.jsonl` del día | Upsert en `vitals_daily_batch` | Sin cambios |
| Query API (Serving) | Exponer `/`, `/realtime`, `/batch`, `/summary`, `/unified/{patient_id}` | `serving/query_api.py::app` | HTTP + PostgreSQL | Respuestas JSON en `:8000` | Sin cambios |
| Launcher GUI | Controlar subprocesos, puertos TCP y contadores en vivo | `main_launcher.py::LambdaCommandCenter` | Acciones usuario + stdout + TCP | Interfaz Tkinter | Sin cambios |

---

## 3. Vista física final (entornos de ejecución y despliegue)

La vista física **no cambió** respecto al estado inicial: el simulador y la nueva suite de pruebas corren como procesos Python locales en el mismo anfitrión Windows 11, y el stack de infraestructura sigue definido en `docker-compose.yml` (sin ejecución en este equipo por ausencia de Docker).

```mermaid
flowchart TB
  subgraph HOST["Anfitrión local confirmado: Windows 11 10.0.26300 (AMD64) · Python 3.12.10 (venv)"]
    TEST["unittest: tests/test_sensor_simulador.py (PROBADO: 14/14 OK)"]
    SIM["data_sources/sensor_simulador.py (CLI y lectura WFDB probados)"]
    OTH["train_model, raw_to_datalake, anomaly_detector,\nscheduler, batch_daily_processor, query_api (:8000), main_launcher"]
    FS[("Disco local: data/raw/100 · data/datalake/2026-11-05\nbatch/mlruns · batch/mlflow.db")]
  end

  subgraph DOCKER["Stack Docker Compose (docker-compose.yml) — NO PROBADO: Docker no instalado"]
    ZK["zookeeper (cp-zookeeper:7.4.0) :2181"]
    KF["kafka (cp-kafka:7.4.0) :9092"]
    INIT["init-kafka (one-shot)"]
    PG[("postgres:15 :5432")]
    MLF["mlflow:latest :5001->5000"]
    GRF["grafana:10.0.0 :3000"]
  end

  TEST -->|"ejecución local en memoria + lectura WFDB"| SIM
  SIM --- FS
  OTH --- FS
  SIM -->|"TCP localhost:9092 (error NoBrokersAvailable probado)"| KF
  OTH -->|"TCP localhost:9092 / :5432 / :5001 (puertos cerrados)"| DOCKER
  KF -->|"TCP zookeeper:2181"| ZK
  GRF -->|"TCP postgres:5432"| PG
```

---

## 4. Vista dinámica final (escenario mejorado en `sensor_simulador.py`)

**Escenario ejecutado y verificado:** invocación acotada de `sensor_simulador.py` con `--patient-id`, `--max-samples`, `--interval-seconds` y `--topic`, lectura real de `data/raw/100` y emisión verificada sobre un productor (probado con `FakeProducer` en `unittest`, y probado sin Kafka vía CLI observando fallo limpio `NoBrokersAvailable` con código `1`).

```mermaid
sequenceDiagram
  participant U as "Usuario / CLI (o main_launcher)"
  participant SIM as "sensor_simulador.py"
  participant FS as "MIT-BIH data/raw/100"
  participant PROD as "Productor Kafka (o FakeProducer en pruebas)"

  U->>SIM: main(argv: --patient-id, --max-samples, --interval-seconds, --topic)
  SIM->>SIM: parse_args() y validate_config()
  alt Argumento inválido
    SIM-->>U: mensaje claro en stderr + exit code 2 (sin abrir Kafka)
  else Argumentos válidos
    SIM->>PROD: create_kafka_producer() / productor inyectado
    alt Broker no disponible
      PROD-->>SIM: NoBrokersAvailable
      SIM-->>U: "Error conectando a Kafka" + exit code 1
    else Productor listo
      SIM->>FS: load_signals() vía resolve_record_path("data/raw/100")
      FS-->>SIM: canal 0 MLII (650,000 muestras)
      loop Hasta max_samples (o continuo si None)
        SIM->>PROD: send(topic, {patient_id, ecg_value, timestamp})
        PROD-->>SIM: future.get(timeout=10.0) (confirmada o excepción -> fallida)
        Note over SIM: Cada 100 intentos imprime formato compatible con main_launcher.py
      end
      SIM->>PROD: flush() y close() (bloque finally)
      SIM-->>U: Resumen intentadas/confirmadas/fallidas + exit code (0 o 1)
    end
  end
```

**Evidencia:** confirmada en `tests/test_sensor_simulador.py` (14/14 pruebas aprobadas en 3.388 s) y en invocaciones CLI reales registradas en `docs/laboratorio_llm/PRUEBAS.md`. El recorrido posterior hacia `raw_to_datalake.py`, `anomaly_detector.py`, `batch_daily_processor.py` y `serving/query_api.py` no sufrió modificaciones y continúa documentado en la vista general anterior.
