# Avance del sábado · propuesta de mejora y arquitectura inicial

> **Nota de fecha y transparencia:** Este documento se elaboró el **2026-12-07** sobre el estado real del repositorio `lambda-architecture`, siguiendo la estructura de `plantillas/AVANCE_SABADO.md`. Todas las afirmaciones se respaldan en lectura de código y comprobaciones reales en el equipo local; los elementos no ejecutados por falta de Docker están marcados explícitamente como `PENDIENTE`.

## 1. Identificación y estado de partida

| Dato | Información |
|---|---|
| Nombre | Rogelio Elian Loera Garay |
| Grupo/equipo | Individual · Equipo Vision |
| Repositorio/ruta de trabajo | `https://github.com/elianlgr/lambda-architecture` (fork público de `https://github.com/jrruiz68/lambda-architecture.git`) |
| Rama y commit inicial | Rama base `master` -> rama de trabajo `laboratorio-llm`; commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (`2026-09-08`, *Correcion en Readme*) |
| Sistema operativo y versión | Microsoft Windows 11 Home Single Language `10.0.26300` (64 bits), CPU AMD Ryzen 7 5700U, Windows PowerShell `5.1.26100.9818` |
| Agente y forma de acceso | Antigravity (IDE/agente local con lectura de archivos, edición y terminal PowerShell en el anfitrión; comprobado en `docs/laboratorio_llm/CONEXION.md`) |
| Cambios locales previos a conservar | `NINGUNO` en archivos rastreados por Git (`git status --short` vacío). Artefactos locales ignorados que se conservan intactos: `.env` (no leído), `venv/` (Python `3.12.10`), `data/raw/100.{atr,dat,hea,xws}`, `data/datalake/2026-11-05/raw_ecg.jsonl` (362,441 registros), `batch/mlflow.db` y `batch/mlruns/`. |

## 2. Arquitectura actual antes del cambio

Los diagramas representan lo observado en el commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`. El detalle completo de contratos y tabla de archivos se encuentra en `docs/laboratorio_llm/ARQUITECTURA.md`.

### Vista estática · módulos, responsabilidades e interfaces

```mermaid
flowchart LR
  RAW[("MIT-BIH\ndata/raw/100")]
  SIM["data_sources/sensor_simulador.py"]
  TRAIN["batch/train_model.py"]
  KAFKA[("Apache Kafka\necg_raw")]
  MLFLOW[("MLflow\nmodel_ecg")]
  INGEST["streaming/raw_to_datalake.py"]
  LAKE[("Data Lake JSONL\ndata/datalake/")]
  SPEED["streaming/anomaly_detector.py"]
  SCHED["batch/scheduler.py"]
  BATCH["batch/batch_daily_processor.py"]
  PG[("PostgreSQL\nmedical_iot")]
  API["serving/query_api.py"]
  GUI["main_launcher.py"]

  RAW -->|"wfdb.rdrecord"| SIM
  RAW -->|"wfdb.rdrecord"| TRAIN
  TRAIN -->|"log_model"| MLFLOW
  SIM -->|"KafkaProducer.send JSON"| KAFKA
  KAFKA -->|"KafkaConsumer earliest"| INGEST
  INGEST -->|"append JSONL"| LAKE
  KAFKA -->|"KafkaConsumer latest"| SPEED
  MLFLOW -->|"load_model"| SPEED
  SPEED -->|"INSERT cardiac_anomalies"| PG
  SCHED -->|"subprocess cada 60s"| BATCH
  LAKE -->|"lectura JSONL"| BATCH
  BATCH -->|"UPSERT vitals_daily_batch"| PG
  PG -->|"SELECT SQL"| API
  GUI -.->|"subprocess.Popen + parseo stdout"| SIM
  GUI -.->|"subprocess.Popen + parseo stdout"| SPEED
```

**Evidencia en archivos/funciones:**
- `data_sources/sensor_simulador.py::run_sensor` (líneas 29–78) lee `data/raw/100` y envía `{patient_id, ecg_value, timestamp}` a Kafka (`ecg_raw`).
- `streaming/raw_to_datalake.py::run_datalake_ingestion` (líneas 26–58) consume `ecg_raw` con `auto_offset_reset='earliest'` y escribe `raw_ecg.jsonl`.
- `batch/train_model.py::train` (líneas 18–64) entrena `IsolationForest` (`window_size=100`) y registra `model_ecg` en MLflow.
- `streaming/anomaly_detector.py::run_anomaly_detector` (líneas 137–194) carga `model_ecg`, evalúa `deque(maxlen=100)` por paciente e inserta en `cardiac_anomalies`.
- `batch/scheduler.py::ejecutar_batch_processor` (líneas 23–48) ejecuta `batch/batch_daily_processor.py::run_batch_processor` (líneas 22–88), que agrupa con Pandas y actualiza `vitals_daily_batch`.
- `serving/query_api.py` expone `/`, `/realtime`, `/batch`, `/summary` y `/unified/{patient_id}` (`get_unified_view`, líneas 120–175).
- `main_launcher.py::update_loop` (líneas 296–310) lee el stdout de `sensor_simulador.py` (`"Enviando segundo"` y `"latidos transmitidos"`) y de `anomaly_detector.py` (`"🚨 ANOMALÍA"`).

**Pendientes:** confirmar en ejecución viva la consulta de Grafana contra PostgreSQL (solo observada en `README.md` y `docker-compose.yml`).

### Vista física · entornos y despliegue

```mermaid
flowchart TB
  subgraph N1["Anfitrión local Windows 11 10.0.26300 — Python 3.12.10 (venv)"]
    P1["Scripts Python: sensor_simulador, train_model,\nraw_to_datalake, anomaly_detector,\nscheduler, batch_daily_processor, query_api, main_launcher"]
    FS[("Disco local: data/raw, data/datalake,\nbatch/mlruns, batch/mlflow.db")]
  end
  subgraph N2["Docker Compose (docker-compose.yml) — PENDIENTE: Docker no instalado"]
    KF["kafka (:9092) + zookeeper (:2181) + init-kafka"]
    PG[("postgres:15 (:5432)")]
    ML["mlflow (:5001->5000)"]
    GR["grafana:10.0.0 (:3000)"]
  end
  P1 --- FS
  P1 -->|"TCP localhost:9092 (no activo)"| KF
  P1 -->|"TCP localhost:5432 (no activo)"| PG
  P1 -->|"HTTP localhost:5001 (no activo)"| ML
  GR -->|"TCP postgres:5432 (config)"| PG
```

**Dónde se ejecuta cada elemento y evidencia:**
- **Confirmado en anfitrión:** Windows 11 `10.0.26300` (AMD64), PowerShell `5.1`, `venv\Scripts\python.exe` (`3.12.10`), con `fastapi 0.162.0`, `uvicorn 0.54.0`, `psycopg2-binary 2.9.13`, `kafka-python-ng 2.2.2`, `wfdb 4.1.2`, `pandas 2.3.3`, `numpy 2.5.4`, `scikit-learn 1.9.1`, `mlflow 3.18.0`, `python-dotenv 1.2.4`.
- **Confirmado en archivo de configuración únicamente:** los 6 servicios en `docker-compose.yml`. En el equipo actual `docker` no existe en `PATH` ni en `C:\Program Files\Docker\Docker\` y los puertos `9092`, `5432`, `5001`, `8000` y `3000` están cerrados.

**Pendientes:** levantar el stack completo en una máquina con Docker Desktop para verificar integración física de red entre contenedores y anfitrión.

### Vista dinámica · recorrido de un escenario existente

**Escenario:** lectura de muestras ECG desde `data/raw/100` en `sensor_simulador.py`, publicación en Kafka (`ecg_raw`), bifurcación hacia Data Lake/Batch y Speed Layer, y consulta unificada vía `GET /unified/{patient_id}`.  
**Resultado esperado:** las muestras se publican como JSON (`patient_id`, `ecg_value`, `timestamp`), se almacenan en `raw_ecg.jsonl`, se agregan en `vitals_daily_batch`, se evalúan en ventanas de 100 muestras hacia `cardiac_anomalies` y `query_api.py` devuelve ambas vistas combinadas.

```mermaid
sequenceDiagram
  participant D as "data/raw/100 (MIT-BIH)"
  participant S as "sensor_simulador.py"
  participant K as "Kafka (ecg_raw)"
  participant L as "raw_to_datalake + batch_daily_processor"
  participant A as "anomaly_detector.py"
  participant P as "PostgreSQL"
  participant Q as "query_api.py"

  S->>D: wfdb.rdrecord("data/raw/100")
  D-->>S: 650,000 muestras canal MLII
  S->>K: send(ecg_raw, payload JSON)
  K->>L: consume(earliest) -> JSONL -> UPSERT vitals_daily_batch
  K->>A: consume(latest) -> predict(100) -> INSERT cardiac_anomalies
  L->>P: persiste resumen diario
  A->>P: persiste alertas tiempo real
  Q->>P: GET /unified/{patient_id} (SELECT batch + speed)
  P-->>Q: respuesta unificada JSON
```

**Evidencia y resultado observado:**
- Comprobado localmente: `wfdb.rdrecord("data/raw/100")` devolvió `fs=360`, `shape=(650000, 2)`, `sig_name=['MLII', 'V5']`.
- Comprobado en datos previos preservados: `data/datalake/2026-11-05/raw_ecg.jsonl` contiene `362,441` líneas con el contrato exacto `{"patient_id": "PACIENTE-100", "ecg_value": -0.145, "timestamp": "2026-11-05T18:33:10.437025"}`.
- **Pendientes:** no se ejecutó el flujo en vivo por ausencia de Docker/Kafka/PostgreSQL/MLflow activos.

## 3. Problema o oportunidad

- **Necesidad concreta:** hacer controlable, acotable y verificable el simulador de sensor `data_sources/sensor_simulador.py` desde línea de comandos sin editar el código fuente.
- **Evidencia observada:**
  1. Aunque el docstring de `data_sources/sensor_simulador.py` (líneas 9–11) indica que ejecutar varias instancias con distintos `patient_id` simula concurrencia hospitalaria, el bloque principal (`if __name__ == "__main__": run_sensor()`, líneas 80–82) no acepta argumentos CLI: `patient_id` siempre es `"PACIENTE-100"`.
  2. El envío está fijado a un bucle infinito `while True:` (línea 57) con `time.sleep(0.01)` fijo (línea 75), lo que impide ejecutar pruebas reproducibles con cantidad acotada de muestras o distinta frecuencia.
  3. `producer.send(TOPIC_NAME, payload)` (línea 66) no distingue muestras intentadas de envíos confirmados ni maneja fallos de entrega ni ejecuta `flush()`/`close()` al terminar.
  4. `RECORD_PATH = 'data/raw/100'` (línea 27) es relativa al directorio actual (CWD), por lo que falla si el script se ejecuta desde otra carpeta (por ejemplo `cd data_sources`).
- **A quién o qué beneficia:** a desarrolladores y estudiantes que necesitan ejecutar demos multi-paciente y pruebas controladas/repetibles; mejora **testabilidad, operabilidad y mantenibilidad**.
- **Por qué importa para este proyecto:** permite validar la entrada de la Arquitectura Lambda de forma determinista y sin modificar código fuente entre ejecuciones, manteniendo intacto el comportamiento actual cuando se lanza desde `main_launcher.py` o sin banderas.
- **Tipo:** Funcionalidad acotada + testabilidad (corresponde al **Reto A** del manual, con resolución segura de `RECORD_PATH`).

*(Alternativas también viables basadas en evidencia real del repositorio: **Reto B**, resolución portable de rutas en `batch/batch_daily_processor.py` y scripts relativos; **Reto C**, endpoints `/health` y `/ready` con `connect_timeout` y códigos HTTP coherentes en `serving/query_api.py`.)*

## 4. Propuesta de mejora pequeña (Recomendada: Reto A)

- **Qué sí se cambiará:**
  - Añadir parseo CLI (`argparse`) en `data_sources/sensor_simulador.py` con opciones `--patient-id`, `--max-samples`, `--interval-seconds` y `--topic` (opcional, por defecto `KAFKA_TOPIC_RAW`/`ecg_raw`, para evitar contaminar el tópico habitual en demos).
  - Validar argumentos (rechazar `--patient-id` vacío, `--max-samples <= 0`, `--interval-seconds < 0` con error claro y código de salida distinto de 0).
  - Permitir inyección de productor/lector para pruebas unitarias sin acoplar lógica de envío a Kafka real; distinguir y reportar **muestras intentadas**, **envíos confirmados** y **fallos**, y asegurar `flush()` y `close()` al terminar un envío acotado o interrumpido.
  - Resolver `RECORD_PATH` de forma segura tomando como respaldo la raíz del proyecto si no existe relativo al CWD, sin alterar la semántica cuando se ejecuta desde la raíz.
  - Agregar pruebas automatizadas con `unittest` en `tests/test_sensor_simulador.py` (sin dependencias externas).
- **Qué queda fuera:**
  - No se añaden anomalías artificiales ni se modifica el modelo ML (`batch/train_model.py`, `streaming/anomaly_detector.py`).
  - No se cambian `docker-compose.yml`, `serving/query_api.py`, `streaming/raw_to_datalake.py`, `batch/batch_daily_processor.py` ni `main_launcher.py`.
  - No se instalan paquetes nuevos ni se modifican archivos de datos en `data/`.
- **Archivos o componentes que podrían cambiar:**
  - `data_sources/sensor_simulador.py` (modificación acotada)
  - `tests/test_sensor_simulador.py` (archivo nuevo de pruebas `unittest`)
  - Documentación en `docs/laboratorio_llm/` (`PROPUESTA.md`, `PRUEBAS.md`, `ARQUITECTURA.md`, `INICIO_RAPIDO.md`, `ENTREGA.md`, `REPORTE_INDIVIDUAL.md`, `CONTEXTO.md`)
- **Interfaces, formatos o responsabilidades que se deben conservar:**
  - Invocación sin argumentos (`python data_sources/sensor_simulador.py` y llamada `run_sensor()` desde `main_launcher.py`): mantiene `patient_id="PACIENTE-100"`, `interval_seconds=0.01`, envío continuo si no se especifica `--max-samples` y tópico `KAFKA_TOPIC_RAW` (`ecg_raw`).
  - Formato exacto del payload JSON: `{"patient_id": str, "ecg_value": float, "timestamp": iso8601_str}`.
  - Formato de progreso en stdout cada 100 muestras (`[DATA SOURCE] Enviando segundo #<n> | <m> latidos transmitidos`) requerido por el parser de `main_launcher.py` (líneas 296–305).
  - Responsabilidad única de `data_sources/sensor_simulador.py` como productor de telemetría hacia Kafka (sin escribir directo a Data Lake ni a PostgreSQL).
- **Efecto previsto en la vista estática:** **cambio menor interno** en `data_sources/sensor_simulador.py` (interfaz CLI + separación de configuración/envío comprobable) y adición de `tests/test_sensor_simulador.py`; las dependencias entre capas de Lambda no cambian.
- **Efecto previsto en la vista física:** **sin cambio** (sigue ejecutándose como proceso Python local en el anfitrión enviando hacia Kafka cuando está disponible).
- **Efecto previsto en la vista dinámica:** **cambio acotado en el inicio y cierre** del simulador: agrega validación inicial de argumentos, condición de paro tras `--max-samples` y cierre explícito (`flush`/`close`) reportando intentadas vs confirmadas vs fallidas; el recorrido de los mensajes hacia Kafka/Speed/Batch/Serving no cambia.
- **Riesgo principal y cómo reducirlo:** romper la ejecución por defecto o el conteo de latidos en `main_launcher.py`; se mitiga conservando los valores por defecto exactos, el formato del mensaje de progreso cada 100 muestras y verificando ambos casos con pruebas `unittest`.

### Criterios de aceptación y comprobación

| Criterio observable | Cómo se comprobará | Entorno requerido | Resultado esperado |
|---|---|---|---|
| Ejecución parametrizada para dos pacientes distintos sin editar código | Prueba `unittest` invocando parseo CLI y `run_sensor` con `--patient-id PACIENTE-101` y `PACIENTE-202` usando productor falso | Windows 11 + `venv\Scripts\python.exe` (3.12.10) | Los payloads emitidos llevan cada `patient_id` solicitado y conservan `ecg_value` (float) y `timestamp` (ISO 8601) |
| Límite de muestras detiene el proceso y libera recursos | Prueba `unittest` con `--max-samples 5 --interval-seconds 0` y lectura real de `data/raw/100` (y señales sintéticas) | Windows 11 + `venv` + `wfdb 4.1.2` | Se intentan exactamente 5 muestras, el proceso termina, se invocan `flush()` y `close()`, y se reportan intentadas vs confirmadas |
| Argumentos inválidos producen error claro | Ejecución CLI real (`sensor_simulador.py --max-samples 0`, `--interval-seconds -1`, `--patient-id "  "`) y `unittest` | Windows 11 + PowerShell + `venv` | Código de salida distinto de 0 y mensaje claro sin intentar conectar a Kafka |
| Distinción entre muestras intentadas, confirmadas y fallidas | Prueba `unittest` con productor falso que falla en 1 de 4 envíos | Windows 11 + `venv` | Resumen reporta `attempted=4`, `confirmed=3`, `failed=1` (no cuenta el fallo como confirmado) |
| Compatibilidad con valores por defecto y `main_launcher.py` | Prueba `unittest` sin argumentos CLI y verificación del formato de salida cada 100 muestras | Windows 11 + `venv` | Defaults idénticos (`PACIENTE-100`, `0.01s`, `ecg_raw`) y línea `[DATA SOURCE] Enviando segundo #1 \| 100 latidos transmitidos` intacta |

*(Límite declarado: las pruebas con productor falso no demuestran entrega real a un broker Apache Kafka; esa validación requerirá Docker/Kafka activo y se declarará como `NO PROBADO` mientras Docker no esté instalado.)*

## 5. Decisión y pendientes

- **Propuesta que acuerda implementar el equipo/estudiante:** **Reto A** — agregar control CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), validación de argumentos, conteo separado de muestras intentadas/confirmadas/fallidas, cierre explícito de recursos (`flush`/`close`) y resolución segura de `RECORD_PATH` en `data_sources/sensor_simulador.py`, respaldado con pruebas `unittest` en `tests/test_sensor_simulador.py`.
- **Motivo de la elección frente a alternativas:** frente a Reto B (rutas portables en múltiples scripts) y Reto C (endpoints de salud en `serving/query_api.py`), el Reto A resuelve una limitación directa documentada en el propio docstring de `sensor_simulador.py`, mantiene el cambio acotado a un solo archivo de aplicación, conserva intactas todas las capas de Lambda y permite verificación real hoy con `wfdb` y `unittest` sin depender de Docker.
- **Pregunta que se resolverá antes de editar código:** confirmada por Rogelio Elian Loera Garay el 2026-12-07 (autoriza implementar el Reto A en modalidad individual, equipo Vision).
- **Siguiente acción concreta:** crear `docs/laboratorio_llm/PROPUESTA.md`, implementar el cambio en `data_sources/sensor_simulador.py`, ejecutar `tests/test_sensor_simulador.py`, revisar el `diff` y cerrar `REPORTE_INDIVIDUAL.md`.
- **Estimación personal de tiempo disponible:** sesión intensiva del 2026-12-07 (alcance deliberadamente acotado para implementarse, probarse y documentarse con rigor en una sola jornada).

## 6. Revisión de este avance

- [x] Confirmé rama (`laboratorio-llm` desde `master`), commit (`a2ca335`) y artefactos locales que no debo sobrescribir.
- [x] Las vistas describen el sistema actual con evidencia en código/configuración y marcan claramente lo pendiente (Docker no instalado).
- [x] El problema está sustentado en archivos y líneas reales del repositorio.
- [x] La propuesta tiene alcance acotado, exclusiones explícitas y criterios comprobables hoy.
- [x] Confirmé la decisión de mejora (Reto A) y los datos de identificación antes de editar código de aplicación.
