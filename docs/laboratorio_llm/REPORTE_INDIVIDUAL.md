# Reporte individual de mejora arquitectónica con apoyo de un LLM

> **Nota de transparencia:** Este reporte fue elaborado el **2026-12-07** con apoyo del agente de programación Antigravity sobre la copia local del repositorio `lambda-architecture`. Cada diagrama, archivo, comando y resultado observado fue verificado contra el repositorio y el equipo real; todo lo dependiente de Docker/Kafka/PostgreSQL se declara explícitamente como `NO PROBADO`.

## 1. Datos de identificación y versión evaluada

| Dato | Información |
|---|---|
| Nombre de quien entrega | Rogelio Elian Loera Garay |
| Grupo y equipo, si aplica | Individual · Equipo Vision |
| Repositorio o copia evaluada | `https://github.com/elianlgr/lambda-architecture` (fork público de `https://github.com/jrruiz68/lambda-architecture.git`) |
| Rama | `laboratorio-llm` (creada desde `master`) |
| Commit inicial | `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (`2026-09-08`, *Correcion en Readme*) |
| Commit final | `bfa89057291f79887e7d5145a6c3970a72a48543` (`2026-12-07`, implementación y pruebas Reto A; seguido por el commit de cierre documental en `laboratorio-llm`) |
| Fecha de elaboración | `2026-12-07` |
| Agente/modelo y forma de acceso | Antigravity (agente local con lectura de archivos, edición y terminal PowerShell en el anfitrión) |
| Sistema operativo usado | Microsoft Windows 11 Home Single Language, versión `10.0.26300` (64 bits), CPU AMD Ryzen 7 5700U, Windows PowerShell `5.1.26100.9818` |

## 2. Resumen ejecutivo

- **Necesidad o problema observado:** en `data_sources/sensor_simulador.py` (commit `a2ca335`), aunque el docstring indica que el simulador puede ejecutarse en paralelo para varios pacientes (`patient_id`), el script no aceptaba argumentos CLI, corría en bucle infinito (`while True`) con retardo fijo (`0.01s`), no distinguía muestras intentadas de confirmadas ni cerraba el productor Kafka (`flush`/`close`), y fallaba al buscar `data/raw/100` fuera de la raíz del repositorio.
- **Mejora propuesta e implementada:** se implementó el **Reto A** en `data_sources/sensor_simulador.py`, agregando opciones CLI validadas (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), distinción de envíos intentados/confirmados/fallidos, liberación garantizada de recursos en `finally`, resolución portable de `RECORD_PATH` y 14 pruebas automatizadas con `unittest` en `tests/test_sensor_simulador.py`, conservando intactos el comportamiento por defecto y el contrato con `main_launcher.py`.
- **Resultado comprobado:** en Windows 11 con `venv\Scripts\python.exe` (Python `3.12.10`), la suite `unittest` aprobó `14/14` pruebas en `3.388s` (incluyendo lectura real del dataset MIT-BIH `data/raw/100` con `wfdb 4.1.2`, pruebas fuera de la raíz y subprocesos CLI); además se comprobaron manualmente `--help` (salida `0`), argumentos inválidos (salida `2`) y fallo limpio sin Kafka (`NoBrokersAvailable`, salida `1`).
- **Limitación más importante:** Docker no está instalado en este equipo y los puertos `9092`, `5432`, `5001`, `8000` y `3000` estuvieron cerrados; por ello, las pruebas de envío usan un productor falso (`FakeProducer`) y **no demuestran entrega real en red hacia un broker Apache Kafka** ni ejecución del pipeline completo con PostgreSQL y MLflow.

## 3. Estado inicial y alcance

### 3.1 Estado del proyecto antes de intervenir

- Commit y rama de partida: rama `master` en commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (`2026-09-08`); se creó la rama `laboratorio-llm` sin alterar `master`.
- Cambios locales previos que se conservaron: `NINGUNO` en archivos rastreados por Git (`git status --short` vacío). Se conservaron intactos los artefactos locales ignorados por `.gitignore`: `.env` (no leído), `venv/`, `data/raw/100.{atr,dat,hea,xws}`, `data/datalake/2026-11-05/raw_ecg.jsonl` (362,441 registros), `batch/mlflow.db` y `batch/mlruns/`.
- Entorno donde se inspeccionó y ejecutó: Windows 11 Home Single Language `10.0.26300` (64 bits), PowerShell `5.1`, Python `3.12.10` (`venv\Scripts\python.exe`), `wfdb 4.1.2`, `kafka-python-ng 2.2.2`, `fastapi 0.162.0`, `pandas 2.3.3`, `scikit-learn 1.9.1`, `mlflow 3.18.0`; sin `pytest`, sin `httpx` y sin Docker instalado.
- Comportamiento inicial que se observó: `wfdb.rdrecord("data/raw/100")` leyó correctamente `650,000` muestras (`360 Hz`, canales `MLII` y `V5`); `data/datalake/2026-11-05/raw_ecg.jsonl` confirmó el esquema JSON `{patient_id, ecg_value, timestamp}`; los puertos locales `9092`, `5432`, `5001`, `8000` y `3000` devolvieron `CLOSED (TimeoutError)`.

### 3.2 Alcance de la mejora

- **Problema y evidencia:** `data_sources/sensor_simulador.py` (líneas 27, 29, 57, 66, 75, 80–82) impedía cambiar `patient_id`, acotar muestras o ajustar intervalo sin editar código, no verificaba confirmación ni cerraba el productor Kafka, y dependía del directorio actual para leer `data/raw/100`.
- **Persona, proceso o calidad beneficiada:** desarrolladores y estudiantes que ejecutan demostraciones multi-paciente o pruebas repetibles; mejora **testabilidad, operabilidad y confiabilidad básica** de la capa de origen.
- **Qué sí incluye:** interfaz CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), validación estricta antes de conectar a Kafka, separación de intentos/confirmaciones/fallos, cierre en `finally` (`flush`/`close`), resolución de `RECORD_PATH` respecto a `PROJECT_ROOT` y 14 pruebas en `tests/test_sensor_simulador.py`.
- **Qué queda fuera:** no se modificaron `streaming/anomaly_detector.py`, `streaming/raw_to_datalake.py`, `batch/train_model.py`, `batch/batch_daily_processor.py`, `batch/scheduler.py`, `serving/query_api.py`, `main_launcher.py`, `docker-compose.yml` ni `requirements.txt`; no se añadieron anomalías sintéticas ni se cambió el modelo ML.
- **Criterios de aceptación definidos antes de implementar:**
  1. Emitir muestras para dos pacientes distintos (`PACIENTE-101` y `PACIENTE-202`) vía CLI sin editar el código fuente.
  2. Detener exactamente tras `--max-samples N` intentos y ejecutar `flush()` y `close()` al terminar.
  3. Rechazar argumentos inválidos con mensaje claro en stderr y salida distinta de `0` sin conectar a Kafka.
  4. Distinguir muestras intentadas, confirmadas y fallidas ante errores del productor.
  5. Conservar los valores por defecto sin argumentos y el formato de progreso en stdout que parsea `main_launcher.py`.
  6. Resolver y leer `data/raw/100` tanto desde la raíz como desde otro directorio de trabajo.

### 3.3 Decisión de diseño

| Alternativa considerada | Ventaja | Costo o riesgo | Decisión |
|---|---|---|---|
| **Reto A: Control CLI, envío acotado y pruebas en `data_sources/sensor_simulador.py`** | Atiende una brecha real documentada en el propio docstring; concentra el cambio en un solo módulo productivo; 100% verificable hoy con `wfdb` y `unittest` sin Docker. | Exige conservar exactamente el modo sin argumentos y el formato de salida consumido por `main_launcher.py`. | **Elegida** por mejor foco, menor riesgo de regresión y máxima verificabilidad local hoy. |
| **Reto B: Rutas portables en todos los scripts del proyecto** | Corrige la dependencia del CWD en varios scripts. | Toca 4–5 módulos distintos (mayor superficie de cambios y pruebas). | **Descartada** como objetivo principal; solo se resolvió `RECORD_PATH` dentro de `sensor_simulador.py`. |
| **Reto C: Endpoints `/health` y `/ready` en `serving/query_api.py`** | Mejora observabilidad HTTP y códigos de estado ante caída de BD. | Sin PostgreSQL ni `httpx` disponibles, la comprobación de disponibilidad real quedaría simulada por completo. | **Descartada** frente a la verificación directa con datos MIT-BIH reales del Reto A. |

**Decisión final del estudiante/equipo:** Rogelio Elian Loera Garay (Equipo Vision) autorizó implementar **Reto A** en `data_sources/sensor_simulador.py` con pruebas automatizadas `unittest` en `tests/test_sensor_simulador.py`.  
**Contratos o límites que se debían preservar:** invocación sin argumentos (`PACIENTE-100`, `interval_seconds=0.01`, bucle continuo, tópico `ecg_raw`), esquema JSON `{"patient_id", "ecg_value", "timestamp"}`, línea de progreso cada 100 muestras (`[DATA SOURCE] Enviando segundo #<n> | <m> latidos transmitidos`) leída por `main_launcher.py` (líneas 296–305), y la responsabilidad exclusiva de `sensor_simulador.py` como productor hacia Kafka.

## 4. Arquitectura antes y después

Las tres vistas siguientes describen la **versión final** correspondiente al commit de código `bfa89057291f79887e7d5145a6c3970a72a48543` en la rama `laboratorio-llm`. La arquitectura inicial previa al cambio se conserva documentada en `docs/laboratorio_llm/AVANCE_SABADO.md`.

### 4.1 Vista estática: componentes y dependencias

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
  GUI -.->|"subprocess.Popen sin args + parseo stdout"| SIM
  GUI -.->|"subprocess.Popen + parseo stdout"| SPEED
```

| Elemento del diagrama | Responsabilidad observada | Archivo, función o configuración | Cambio realizado |
|---|---|---|---|
| `sensor_simulador.py` | Leer ECG MIT-BIH, validar parámetros CLI, producir eventos JSON en Kafka y reportar intentadas/confirmadas/fallidas | `data_sources/sensor_simulador.py` (`parse_args`, `validate_config`, `resolve_record_path`, `load_signals`, `run_sensor`, `main`) | **Sí** — se añadieron opciones CLI, validación, confirmación por envío, cierre en `finally` y resolución de ruta. |
| `test_sensor_simulador.py` | Validar automáticamente el simulador sin depender de Kafka activo | `tests/test_sensor_simulador.py::TestSensorSimulador` | **Sí (nuevo)** — 14 pruebas `unittest` con `FakeProducer` y lectura real de `data/raw/100`. |
| `train_model.py` | Entrenar `IsolationForest` y registrar `model_ecg` en MLflow | `batch/train_model.py::train` | No. |
| `raw_to_datalake.py` | Consumir `ecg_raw` (`earliest`) y persistir JSONL append-only | `streaming/raw_to_datalake.py::run_datalake_ingestion` | No. |
| `anomaly_detector.py` | Inferir anomalías en ventana deslizante de 100 muestras e insertar en `cardiac_anomalies` | `streaming/anomaly_detector.py::run_anomaly_detector` | No. |
| `scheduler.py` / `batch_daily_processor.py` | Ejecutar cada 60 s la agregación diaria Pandas hacia `vitals_daily_batch` | `batch/scheduler.py`, `batch/batch_daily_processor.py` | No. |
| `query_api.py` | Exponer `/`, `/realtime`, `/batch`, `/summary`, `/unified/{patient_id}` | `serving/query_api.py::app` | No. |
| `main_launcher.py` | Orquestar procesos por GUI Tkinter y parsear stdout del simulador/detector | `main_launcher.py::LambdaCommandCenter` | No (contrato de stdout preservado). |

**Descripción y evidencia:** todas las cajas y flechas fueron verificadas directamente leyendo los archivos fuente del repositorio. El único cambio estructural en la vista estática es la descomposición interna del simulador y la incorporación del módulo de pruebas `tests/test_sensor_simulador.py`; la separación entre capas de la Arquitectura Lambda se mantuvo intacta.

### 4.2 Vista física: despliegue y entorno de ejecución

```mermaid
flowchart TB
  subgraph N1["Anfitrión local confirmado — Windows 11 10.0.26300 (AMD64) · Python 3.12.10 (venv)"]
    TST["unittest: tests/test_sensor_simulador.py (PROBADO)"]
    SIM["data_sources/sensor_simulador.py (CLI + WFDB PROBADO)"]
    APP["train_model, raw_to_datalake, anomaly_detector,\nscheduler, batch_daily_processor, query_api (:8000), main_launcher"]
    FS[("Disco local: data/raw/100 · data/datalake/2026-11-05\nbatch/mlruns · batch/mlflow.db")]
  end
  subgraph N2["Contenedores Docker Compose (docker-compose.yml) — NO PROBADO (Docker no instalado)"]
    KF["kafka (:9092) + zookeeper (:2181) + init-kafka"]
    PG[("postgres:15 (:5432)")]
    ML["mlflow (:5001->5000)"]
    GR["grafana:10.0.0 (:3000)"]
  end
  TST -->|"llamadas en proceso + subproceso CLI"| SIM
  SIM --- FS
  APP --- FS
  SIM -->|"TCP localhost:9092 (puerto cerrado; fallo probado)"| KF
  APP -->|"TCP localhost:9092 / :5432 / :5001 (puertos cerrados)"| N2
  GR -->|"TCP postgres:5432 (definido en compose/README)"| PG
```

| Nodo o entorno | Elementos que ejecuta/aloja | Tecnología y versión confirmadas | Evidencia o estado |
|---|---|---|---|
| Anfitrión local Windows 11 | `sensor_simulador.py`, `test_sensor_simulador.py`, resto de scripts Python y archivos locales en disco | Windows 11 `10.0.26300` (64 bits), PowerShell `5.1`, Python `3.12.10`, `wfdb 4.1.2`, `kafka-python-ng 2.2.2`, `fastapi 0.162.0`, `pandas 2.3.3` | **Confirmado y probado** (`14/14` pruebas y lectura real de `data/raw/100`). |
| Stack Docker Compose (`docker-compose.yml`) | `zookeeper`, `kafka`, `init-kafka`, `postgres`, `mlflow`, `grafana` | Imágenes definidas en `docker-compose.yml` (`cp-kafka:7.4.0`, `postgres:15`, `grafana:10.0.0`, `mlflow:latest`) | **NO PROBADO**: `docker` no encontrado en `PATH` ni en `Program Files`; puertos `9092/5432/5001/8000/3000` cerrados. |

**Descripción, diferencias entre entornos y evidencia:** la vista física **no cambió** respecto al estado inicial porque la mejora no añade servicios, puertos ni contenedores. Toda la validación se realizó en el anfitrión Windows 11; la comunicación de red con el stack Docker permanece sin verificar hasta disponer de un entorno con Docker Desktop.

### 4.3 Vista dinámica: escenario en tiempo de ejecución

**Escenario elegido:** ejecución acotada de `data_sources/sensor_simulador.py` con argumentos CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), incluyendo manejo de errores de validación, lectura real del registro `data/raw/100` y control de envíos confirmados vs fallidos con cierre de recursos.  
**Resultado esperado:** argumentos inválidos abortan antes de abrir Kafka (salida `2`); con argumentos válidos lee `data/raw/100`, emite exactamente `N` intentos con esquema JSON válido, distingue confirmados de fallidos, invoca `flush()` y `close()` e imprime el resumen final; sin Kafka activo reporta `NoBrokersAvailable` (salida `1`).  
**Resultado observado:** todos los comportamientos anteriores se cumplieron exactamente en las 14 pruebas `unittest` (`FakeProducer` + lectura real `wfdb`) y en las 4 ejecuciones manuales por PowerShell (ver `docs/laboratorio_llm/PRUEBAS.md`).

```mermaid
sequenceDiagram
  participant U as "Usuario / CLI (PowerShell o unittest)"
  participant S as "sensor_simulador.py"
  participant D as "MIT-BIH data/raw/100"
  participant P as "Productor (KafkaProducer o FakeProducer)"

  U->>S: main(argv: --patient-id, --max-samples, --interval-seconds, --topic)
  S->>S: parse_args() -> validate_config()
  alt Parámetro inválido
    S-->>U: error claro en stderr (exit 2, sin conectar a Kafka)
  else Parámetros válidos
    S->>P: create_kafka_producer() o productor inyectado
    alt Broker no disponible (probado en CLI local)
      P-->>S: NoBrokersAvailable
      S-->>U: "Error conectando a Kafka" (exit 1)
    else Productor disponible (probado con FakeProducer)
      S->>D: load_signals() vía resolve_record_path("data/raw/100")
      D-->>S: 650,000 muestras canal MLII
      loop Hasta attempted == max_samples
        S->>P: send(topic, {patient_id, ecg_value, timestamp})
        P-->>S: future.get(timeout=10.0) -> confirmed += 1 o failed += 1
        Note over S: Cada 100 intentos imprime "[DATA SOURCE] Enviando segundo #n | m latidos transmitidos"
      end
      S->>P: flush() y close() en bloque finally
      S-->>U: Resumen intentadas/confirmadas/fallidas + exit code (0 o 1)
    end
  end
```

**Descripción y evidencia por paso:**
1. `parse_args()` y `validate_config()` (`data_sources/sensor_simulador.py`, líneas 41–137) validan antes de instanciar `KafkaProducer` — verificado con `test_parse_args_rejects_invalid_values` y subproceso CLI `--max-samples 0` (salida `2`).
2. `create_kafka_producer()` (líneas 164–169) falla limpio con `NoBrokersAvailable` y código `1` cuando Kafka está apagado — verificado por CLI real.
3. `load_signals()` + `resolve_record_path()` (líneas 140–161) cargan `data/raw/100` desde la raíz o desde `$env:TEMP` — verificado con `test_bounded_run_reads_real_mitbih_dataset_and_releases_resources` y `test_resolve_record_path_works_from_outside_project_root`.
4. El bucle de envío (líneas 258–308) consulta `future.get(timeout=send_timeout)`, cuenta separadamente `attempted`, `confirmed` y `failed`, conserva la línea cada 100 muestras para `main_launcher.py`, y el bloque `finally` (líneas 313–332) garantiza `flush()` y `close()` antes de construir el resultado — verificado con 8 pruebas dedicadas en `tests/test_sensor_simulador.py`.

### 4.4 Correspondencia y efecto de la mejora

| Elemento o relación modificada | Vista estática | Vista física | Vista dinámica | Evidencia en código/prueba |
|---|---|---|---|---|
| `data_sources/sensor_simulador.py` | Incorpora interfaz CLI y helpers (`parse_args`, `validate_config`, `resolve_record_path`, `load_signals`, `main`). | Sin cambios (sigue siendo proceso Python local en Windows 11). | Agrega validación previa, paro en `--max-samples`, `future.get()`, conteo de fallos y cierre `flush`/`close`. | `data_sources/sensor_simulador.py` (commit `bfa8905`) y `tests/test_sensor_simulador.py`. |
| `tests/test_sensor_simulador.py` | Nuevo módulo de pruebas que depende solo del simulador y de `unittest`. | Corre en el mismo anfitrión Windows 11 (`venv`). | Ejercita el escenario acotado, errores y contratos usando `FakeProducer` y `data/raw/100`. | `.\venv\Scripts\python.exe -m unittest discover -s tests -v` (`14/14 OK`). |
| Contrato `sensor_simulador` -> `main_launcher.py` y Kafka | Relación y formato preservados sin tocar `main_launcher.py` ni consumidores. | Sin cambios. | La línea cada 100 muestras mantiene el formato exacto y el payload conserva `{patient_id, ecg_value, timestamp}`. | `test_progress_line_preserves_main_launcher_parser_contract` y `test_bounded_run_reads_real_mitbih_dataset_and_releases_resources`. |

**Coherencia entre las vistas:** todos los nombres de archivos (`data_sources/sensor_simulador.py`, `tests/test_sensor_simulador.py`, `main_launcher.py`), símbolos (`run_sensor`, `parse_args`, `resolve_record_path`) y recursos (`data/raw/100`, tópico `ecg_raw`) coinciden entre las tres vistas. El componente lógico `sensor_simulador.py` corre físicamente en el anfitrión Windows 11 y participa en el paso inicial de ingestión del escenario dinámico.  
**Pendientes o inferencias:** el paso posterior de entrega real en red hacia Apache Kafka y consumo en `raw_to_datalake.py` / `anomaly_detector.py` se infiere por inspección del contrato JSON mantenido, pero queda marcado como `NO PROBADO` hasta ejecutar con Docker activo.

## 5. Implementación y cuidado de la arquitectura

### 5.1 Cambios realizados

| Archivo | Cambio realizado | Razón | Efecto arquitectónico esperado |
|---|---|---|---|
| `data_sources/sensor_simulador.py` | Se añadieron argumentos CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), `validate_config`, `resolve_record_path`, verificación con `future.get()`, conteo separado intentadas/confirmadas/fallidas, `flush()`/`close()` en `finally`, manejo de `KeyboardInterrupt` y códigos de salida en `main()`. | Resolver las limitaciones del simulador (Reto A) permitiendo pruebas y demos repetibles sin editar código. | Mejora interna en la capa de origen; preserva intactas las responsabilidades y contratos con Kafka y `main_launcher.py`. |
| `tests/test_sensor_simulador.py` | Creación de 14 pruebas automatizadas con `unittest` y `FakeProducer` cubriendo CLI, validación, límites, fallos de envío/cierre, lectura real MIT-BIH, resolución fuera de raíz y formato de salida. | Verificar de forma reproducible los criterios de aceptación sin instalar dependencias nuevas. | Añade cobertura automatizada sin impactar el despliegue productivo. |
| `AGENTS.md` y `docs/laboratorio_llm/*.md` | Documentación de acuerdos, conexión, contexto, arquitectura inicial/final, avance, propuesta, pruebas, portabilidad, inicio rápido, entrega y reporte individual. | Trazabilidad verificable del laboratorio y reproducibilidad. | Sin efecto en tiempo de ejecución. |

- **Responsabilidad que se mantuvo o se reasignó:** `data_sources/sensor_simulador.py` mantuvo exactamente su responsabilidad única de leer señales ECG y producir mensajes al bus Kafka; no asumió responsabilidades de almacenamiento, inferencia ML ni consulta.
- **Interfaces/formato/configuración que se conservaron:** firma compatible de `run_sensor(patient_id="PACIENTE-100", ...)`, variables de entorno `KAFKA_BROKER` y `KAFKA_TOPIC_RAW`, esquema JSON `{patient_id, ecg_value, timestamp}` y línea de progreso `[DATA SOURCE] Enviando segundo #<n> | <m> latidos transmitidos` (verificada contra `main_launcher.py` líneas 296–305).
- **Cambios descartados por quedar fuera de alcance:** refactor de rutas en `batch/train_model.py`, `batch/batch_daily_processor.py` y `streaming/raw_to_datalake.py`, endpoints `/health`/`/ready` en `serving/query_api.py` y generación de anomalías sintéticas.
- **Revisión del diff:** realizada el 2026-12-07 comparando `git diff` contra el commit `1475f76` / `a2ca335`. Se detectaron y corrigieron **dos defectos concretos** antes del commit final `bfa8905`:
  1. En `run_sensor()`, los `return` anticipados ante `read_error` y `empty_signals` dentro del bloque `try:` construían el diccionario antes de ejecutar `finally:`, por lo que un fallo posterior en `flush()`/`close()` no se reflejaba en `cleanup_ok`. Se refactorizó el flujo a un único `return` posterior a `finally:`.
  2. Si todos los envíos eran exitosos pero fallaba `close()`, el estado se clasificaba ambiguamente como `partial_failure`/`send_error`. Se incorporó el estado explícito `cleanup_error` y se agregaron pruebas específicas (`test_cleanup_failure_is_reported_accurately` y `test_cleanup_failure_during_empty_signals_reflected_in_result`), pasando de 10 a 14 pruebas aprobadas.

### 5.2 Pruebas y comprobaciones

| Comando o paso reproducible | Entorno | Resultado esperado | Resultado observado | Evidencia/archivo | Estado |
|---|---|---|---|---|---|
| `.\venv\Scripts\python.exe -m unittest discover -s tests -v` (desde raíz) | Windows 11 `10.0.26300`, PowerShell `5.1`, Python `3.12.10` (`venv`), sin Docker | 14 pruebas automatizadas en verde (incluye lectura real `data/raw/100` y `FakeProducer`) | `Ran 14 tests in 3.388s` — `OK` (exit `0`) | `tests/test_sensor_simulador.py`, `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --help` (manual CLI) | Windows 11, PowerShell `5.1`, Python `3.12.10` | Ayuda con `--patient-id`, `--max-samples`, `--interval-seconds`, `--topic` y salida `0` | Ayuda completa impresa; `EXIT_CODE=0` | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --max-samples 0` (manual CLI) | Windows 11, PowerShell `5.1`, Python `3.12.10` | Error claro sin intentar conectar a Kafka y salida `2` | `error: --max-samples debe ser un entero mayor o igual a 1.`; `EXIT_CODE=2` | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| Invocación desde `$env:TEMP` con `--interval-seconds -1` (manual CLI) | Windows 11, PowerShell `5.1`, CWD=`%TEMP%` | Error claro y salida `2` fuera de raíz | `error: --interval-seconds debe ser un número finito mayor o igual a 0.`; `EXIT_CODE=2` | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --patient-id PACIENTE-101 --max-samples 3 --interval-seconds 0 --topic ecg_test` (manual CLI sin Kafka) | Windows 11, PowerShell `5.1`, Kafka apagado (`:9092` cerrado) | Error controlado de conexión y salida `1` | `Error conectando a Kafka: NoBrokersAvailable`; `EXIT_CODE=1` | `docs/laboratorio_llm/PRUEBAS.md` | **PASA** |
| Envío real al tópico `ecg_test` contra Apache Kafka en Docker (integración) | Requiere Docker Desktop + `docker-compose up -d` | Mensajes visibles en broker Kafka real y consumibles por `raw_to_datalake.py` | No ejecutado por ausencia de Docker en el equipo | `docs/laboratorio_llm/PRUEBAS.md` | **NO PROBADO** |

*Separación explícita:* las pruebas automatizadas con `FakeProducer` validan la lógica del simulador y la lectura real de `data/raw/100`, pero no demuestran disponibilidad ni entrega real contra Apache Kafka.

### 5.3 Portabilidad y diferencias entre sistemas operativos

No se realizó una migración completa de portabilidad del proyecto; únicamente se incluyeron dos ajustes acotados dentro del Reto A (resolución de `RECORD_PATH` respecto a `PROJECT_ROOT` y `reconfigure(encoding="utf-8", errors="replace")` en `main()` para PowerShell en Windows) y se documentó el entorno probado en `docs/laboratorio_llm/PORTABILIDAD.md`.

- **Problema reproducible:** en el código original, `RECORD_PATH = 'data/raw/100'` fallaba al invocar el simulador desde fuera de la raíz del repositorio, y PowerShell 5.1 puede tener conflictos de codificación con caracteres acentuados.
- **Causa confirmada o hipótesis:** causa confirmada por inspección de `data_sources/sensor_simulador.py` (línea 27) y verificada con prueba desde directorio temporal.
- **Ajuste realizado:** `resolve_record_path()` basado en `PROJECT_ROOT` y `sys.stdout.reconfigure(encoding="utf-8", errors="replace")` en `main()`.
- **Sistemas/entornos probados:** Windows 11 `10.0.26300` (AMD64), PowerShell `5.1`, Python `3.12.10` (`PASA`); Linux, macOS y Docker (`NO PROBADO`).
- **Límite de la afirmación de compatibilidad:** no se probó en macOS, Linux ni en contenedores Docker, y los demás scripts del repositorio no fueron modificados.

| Entorno probado | Versión | Comando/caso | Resultado | Evidencia |
|---|---|---|---|---|
| Windows 11 Home Single Language | `10.0.26300` · PowerShell `5.1` · Python `3.12.10` | `unittest` (14 pruebas, incluye CWD temporal) y CLI real | **PASA** | `docs/laboratorio_llm/PRUEBAS.md` |
| Linux / macOS / Docker Desktop | N/D | Cualquier ejecución | **NO PROBADO** | `docs/laboratorio_llm/PORTABILIDAD.md` |

## 6. Uso del agente de LLM

| Tarea solicitada | Qué contexto/instrucción le diste | Qué generó o modificó | Qué verificaste y qué corregiste |
|---|---|---|---|
| Inspección inicial y conexión | Se indicó la carpeta del kit (`Kit_Lambda_LLM_UAZ`) y el repositorio local `lambda-architecture`, solicitando avanzar de forma real y ordenada. | Verificó Git, entorno Windows/Python/Docker, leyó los módulos y creó rama `laboratorio-llm`, `AGENTS.md`, `CONEXION.md`, `CONTEXTO.md`, `ARQUITECTURA.md` y `AVANCE_SABADO.md`. | Se confirmó que `master` quedó intacto en `a2ca335`, que no se tocó `.env` ni `data/datalake/2026-11-05` y se definieron datos personales y elección de propuesta antes de editar código. |
| Selección e implementación del Reto A | Se autorizó implementar el plan del Reto A en `data_sources/sensor_simulador.py` y `tests/test_sensor_simulador.py`. | Implementó parseo CLI, validación, `resolve_record_path`, verificación `future.get()`, cierre en `finally` y 10 pruebas iniciales en `unittest`. | Se ejecutaron las pruebas y las comprobaciones CLI reales (`--help`, `--max-samples 0` y sin Kafka). |
| Revisión crítica del diff | Revisar casos límite y defectos reales en el `diff` de `sensor_simulador.py`. | Detectó 2 defectos reales (`cleanup_ok` desactualizado en `return` anticipado dentro de `try:` y estado ambiguo ante fallo de `close()`). | Se aplicó el refactor a un único `return` post-`finally`, se añadió estado `cleanup_error` y se amplió la suite a 14 pruebas (`14/14 OK`). |
| Documentación final y cierre | Actualizar vistas finales y generar `PROPUESTA.md`, `PRUEBAS.md`, `PORTABILIDAD.md`, `INICIO_RAPIDO.md`, `ENTREGA.md` y `REPORTE_INDIVIDUAL.md`. | Generó la documentación trazada al commit `bfa8905` y a salidas reales. | Se revisó que las limitaciones de Docker/Kafka figuren explícitamente como `NO PROBADO` y que las fechas y commits sean reales. |

- **Una sugerencia del agente que acepté:** concentrar el alcance en el **Reto A** (`data_sources/sensor_simulador.py` + `unittest` estándar) en lugar de tocar múltiples módulos o requerir Docker/paquetes adicionales, porque permitió verificación real inmediata con el dataset MIT-BIH existente.
- **Una sugerencia o corrección que adapté/rechacé:** inicialmente solicité ajustar el trabajo como si se hubiera comenzado en noviembre; el agente aclaró correctamente que no se debían falsificar fechas ni commits retroactivos, por lo que decidí entregar el trabajo real y transparente con fecha y commits reales del 2026-12-07. Asimismo, durante la revisión del código se rechazó la primera versión con retornos anticipados dentro de `try:` para garantizar reporte fiel de errores de cierre.
- **Cómo comprobé que el agente trabajó sobre mi repositorio y versión:** se verificó el commit base real `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`, la presencia de mi archivo histórico local `data/datalake/2026-11-05/raw_ecg.jsonl` (362,441 líneas), el intérprete `venv\Scripts\python.exe` (Python 3.12.10) y los commits creados en la rama `laboratorio-llm`.
- **Información que no se compartió con el agente:** el contenido del archivo `.env` (excluido por regla de seguridad en `AGENTS.md` y no leído durante toda la sesión).

## 7. Reflexión individual

> *(Nota para Rogelio: revisa estas 5 respuestas y ajústalas con tus propias palabras antes de entregar, ya que en la presentación individual deberás explicarlas.)*

1. **¿Qué entendiste sobre la arquitectura que no tenías claro antes?** Comprendí cómo se acoplan realmente las capas en el código: `sensor_simulador.py` no solo publica JSON a Kafka (`ecg_raw`), sino que además mantiene un contrato implícito de consola con `main_launcher.py` (que parsea la cadena `"Enviando segundo"` y `"latidos transmitidos"` para actualizar los contadores en Tkinter). También quedó claro que `raw_to_datalake.py` usa `earliest` para proteger el *Master Dataset* inmutable mientras `anomaly_detector.py` usa `latest` para baja latencia, y que ambos convergen en PostgreSQL para el *Merge* de `serving/query_api.py`.
2. **¿Qué decisión de diseño tomaste o defendiste personalmente?** Elegí acotar el trabajo al Reto A sobre un único componente (`data_sources/sensor_simulador.py`) en vez de dispersar cambios en varios scripts o en la API, priorizando conservar intacto el modo por defecto sin banderas y el formato de logs hacia `main_launcher.py`. Eso permitió diseñar, probar y revisar el cambio por completo sin introducir regresiones en Speed, Batch ni Serving.
3. **¿Qué evidencia te permite decir que la mejora funciona o qué te impide afirmarlo todavía?** Las 14 pruebas en `tests/test_sensor_simulador.py` (incluyendo lectura real de `data/raw/100` con `wfdb`, resolución desde directorio temporal y subprocesos CLI) y las pruebas manuales en PowerShell demuestran que el parseo, la validación, el paro acotado, el conteo de intentadas/confirmadas/fallidas y el cierre funcionan correctamente. Sin embargo, no puedo afirmar todavía la entrega en red contra un clúster Kafka real porque Docker no está instalado en este equipo.
4. **¿Qué límite o riesgo arquitectónico revisarías en una siguiente iteración?** Revisaría dos puntos que quedaron visibles durante la inspección: (a) probar el envío acotado contra un broker Kafka real en un tópico aislado (`--topic ecg_test`) para medir el impacto real de confirmar cada mensaje con `future.get()` a 100 Hz; y (b) el manejo de errores en `serving/query_api.py::get_unified_view()`, que actualmente devuelve HTTP `200` con `{"status": "error"}` si aún no existe la tabla `vitals_daily_batch`.
5. **¿Qué harías distinto al trabajar con un agente la próxima vez?** Empezaría desde la primera semana creando el contexto (`AGENTS.md` y `CONTEXTO.md`) y verificaría Docker/servicios antes de planear pruebas de integración; además, mantendría siempre el hábito de pedir primero un plan acotado y hacer una revisión crítica del `diff`, ya que esa segunda revisión detectó dos defectos reales en el manejo de `finally:` que las primeras pruebas no habían cubierto.

## 8. Reproducción y archivos de entrega

Instrucciones probadas el 2026-12-07 para reproducir la comprobación principal sin secretos ni dependencias externas:

1. **Prerrequisitos y versiones:** Windows 11 (64 bits), PowerShell 5.1, Python `3.12.10` en `venv\Scripts\python.exe` con las dependencias de `requirements.txt` y el registro MIT-BIH en `data/raw/100.dat` y `data/raw/100.hea`.
2. **Preparación/configuración segura:** situarse en la rama `laboratorio-llm` (`git switch laboratorio-llm`). No se requieren credenciales reales para ejecutar la suite de pruebas; si falta `.env`, usar valores de ejemplo de `.env.example`.
3. **Directorio y comando exactos (desde la raíz `lambda-architecture` en PowerShell):**
   ```powershell
   .\venv\Scripts\python.exe -m unittest discover -s tests -v
   .\venv\Scripts\python.exe data_sources/sensor_simulador.py --help
   .\venv\Scripts\python.exe data_sources/sensor_simulador.py --max-samples 0
   ```
4. **Señal que indica el resultado esperado:** `unittest` imprime `Ran 14 tests in ...s` y `OK` (exit `0`); `--help` muestra las 4 opciones (exit `0`); `--max-samples 0` imprime el error de validación en stderr (exit `2`) sin abrir conexión a Kafka.
5. **Cómo detener o limpiar la ejecución:** las pruebas y ejecuciones acotadas terminan automáticamente sin escribir archivos en `data/datalake/` ni modificar `data/raw/`.
6. **Límites o pasos que no se pudieron reproducir:** la demo contra Apache Kafka real (`docker-compose up -d`) y el flujo completo con PostgreSQL, MLflow y Grafana no se reprodujeron por falta de Docker en este equipo.

### Lista de archivos enlazados

- [Código modificado: `data_sources/sensor_simulador.py`](../../data_sources/sensor_simulador.py)
- [Pruebas automatizadas: `tests/test_sensor_simulador.py`](../../tests/test_sensor_simulador.py)
- [Propuesta y decisión de diseño](./PROPUESTA.md)
- [Avance inicial y vistas antes del cambio](./AVANCE_SABADO.md)
- [Registro de pruebas y evidencias](./PRUEBAS.md)
- [Arquitectura final (vistas estática, física y dinámica)](./ARQUITECTURA.md)
- [Contexto y conexión del laboratorio](./CONTEXTO.md)
- [Notas de portabilidad](./PORTABILIDAD.md)
- [Guía de inicio rápido](./INICIO_RAPIDO.md)
- [Índice de entrega](./ENTREGA.md)
- Commit de implementación y pruebas: `bfa89057291f79887e7d5145a6c3970a72a48543` (rama `laboratorio-llm`)

## 9. Lista de revisión antes de entregar

- [x] El reporte identifica el commit final y el entorno realmente usado.
- [x] La vista estática muestra responsabilidades y dependencias rastreables al código.
- [x] La vista física separa los nodos/entornos reales y no confunde componente con contenedor Docker.
- [x] La vista dinámica explica un escenario observable en tiempo de ejecución.
- [x] Las tres vistas describen la misma versión y usan nombres coherentes.
- [x] Cada caja y relación importante tiene evidencia o está marcada como pendiente/inferencia.
- [x] La mejora y sus exclusiones están delimitadas.
- [x] Los criterios de aceptación se relacionan con pruebas ejecutadas.
- [x] Los resultados no probados y las limitaciones se declaran claramente.
- [x] Los cambios previos del repositorio se conservaron y los cambios propios se identifican.
- [ ] Revisé personalmente los diagramas, el diff, las pruebas y las conclusiones *(marcar una vez que Rogelio revise y personalice la Sección 7 antes de subir la entrega)*.
- [x] El reporte incluye análisis individual trazado al trabajo real.
