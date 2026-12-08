# Propuesta de mejora acotada (Reto A · Equipo Vision)

**Autor:** Rogelio Elian Loera Garay (Individual · Equipo Vision)  
**Fecha:** 2026-12-07  
**Commit base:** `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` (rama `laboratorio-llm`)  
**Estado:** Implementada y verificada localmente (commit de código `bfa89057291f79887e7d5145a6c3970a72a48543`).

---

## 1. Problema observado y evidencia

En `data_sources/sensor_simulador.py` (commit `a2ca335`) se identificaron cuatro limitaciones concretas:

1. **Inconsistencia entre documentación y ejecución CLI:** el docstring (líneas 9–11) indica que el simulador escala ejecutando múltiples scripts con distintos `patient_id`, pero `if __name__ == "__main__": run_sensor()` (líneas 80–82) no acepta argumentos CLI; siempre usa `"PACIENTE-100"`.
2. **Ejecución infinita y cadencia fija:** el bucle `while True:` (línea 57) y `time.sleep(0.01)` (línea 75) impiden realizar demostraciones o pruebas acotadas a `N` muestras o con frecuencia controlada sin editar el código fuente.
3. **Ausencia de verificación de entrega y liberación de recursos:** `producer.send(TOPIC_NAME, payload)` (línea 66) no comprueba el resultado del envío (`FutureRecordMetadata.get()`), incrementa `sample_count` aunque ocurra un error y no invoca `producer.flush()` ni `producer.close()` al detenerse.
4. **Dependencia del directorio de trabajo actual (CWD):** `RECORD_PATH = 'data/raw/100'` (línea 27) falla si el script se ejecuta fuera de la raíz del repositorio (por ejemplo, desde `data_sources/`).

---

## 2. Atributos de calidad beneficiados

- **Testabilidad y operabilidad:** permite pruebas deterministas y demos multi-paciente reproducibles desde terminal sin editar código fuente.
- **Confiabilidad básica del origen:** separa intentos de envíos confirmados, reporta fallos explícitamente y libera el productor Kafka al terminar.
- **Portabilidad de invocación:** resuelve la ruta del dataset `data/raw/100` respecto a la raíz del repositorio cuando no existe relativa al CWD.

---

## 3. Alternativas evaluadas y decisión

| Alternativa | Ventaja | Costo o riesgo | Decisión |
|---|---|---|---|
| **Reto A: Control CLI y envío acotado en `data_sources/sensor_simulador.py`** | Atiende una brecha directa del docstring del simulador; modifica un solo módulo productivo; 100% verificable hoy con lectura real MIT-BIH (`wfdb`) y `unittest` sin Docker. | Requiere cuidar estrictamente la compatibilidad del modo sin argumentos y del formato de logs que parsea `main_launcher.py`. | **Elegida** por Rogelio Elian Loera Garay (Equipo Vision). |
| **Reto B: Resolución portable de rutas en múltiples scripts** | Mejora la ejecución desde cualquier carpeta en varios componentes. | Dispersa cambios en 4–5 archivos (`sensor_simulador`, `train_model`, `raw_to_datalake`, `batch_daily_processor`, `main_launcher`) con mayor superficie de regresión. | **Descartada** como objetivo principal; solo se incluye resolución segura de `RECORD_PATH` dentro de `sensor_simulador.py`. |
| **Reto C: Endpoints `/health` y `/ready` en `serving/query_api.py`** | Mejora observabilidad HTTP y códigos de estado ante caída de PostgreSQL. | Sin PostgreSQL real ni `httpx` instalado, todas las pruebas de disponibilidad real dependerían de dobles y pruebas HTTP adicionales. | **Descartada** para esta iteración por menor relación evidencia real / alcance frente a Reto A. |

**Elección confirmada:** se autoriza implementar **Reto A** en `data_sources/sensor_simulador.py` con pruebas automatizadas en `tests/test_sensor_simulador.py`.

---

## 4. Escenario de calidad

| Elemento | Descripción |
|---|---|
| **Fuente** | Estudiante o desarrollador ejecutando pruebas o demos desde terminal (o `main_launcher.py` en modo por defecto). |
| **Estímulo** | Invocación de `data_sources/sensor_simulador.py` con argumentos válidos (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), con argumentos inválidos o sin argumentos. |
| **Entorno** | Windows 11 `10.0.26300`, PowerShell 5.1, `venv\Scripts\python.exe` (Python `3.12.10`), con dataset local `data/raw/100` y sin Docker activo (productor falso en pruebas unitarias). |
| **Elemento afectado** | Módulo `data_sources/sensor_simulador.py` (capa de origen / *Data Source*). |
| **Respuesta** | Valida argumentos antes de conectar a Kafka; emite payloads con el contrato JSON esperado hasta alcanzar `--max-samples`; distingue intentadas, confirmadas y fallidas; ejecuta `flush()` y `close()`; y sin argumentos preserva el comportamiento original. |
| **Medida de respuesta** | 100% de pruebas `unittest` aprobadas (parseo, validación con código de salida `2`, límite exacto de `N` muestras, conteo exacto de confirmadas vs fallidas, resolución fuera de raíz y compatibilidad con el parser de `main_launcher.py`). |

---

## 5. Alcance, exclusiones y contratos preservados

### Sí se incluye
- Parseo CLI con `argparse`: `--patient-id`, `--max-samples`, `--interval-seconds` y `--topic`.
- Validación estricta de valores antes de crear conexiones externas.
- Separación de funciones comprobables (`build_arg_parser`, `parse_args`, `validate_config`, `resolve_record_path`, `load_signals`, `run_sensor`, `main`).
- Distinción explícita entre muestras intentadas, confirmadas y fallidas, más liberación garantizada (`flush()`/`close()`) en bloque `finally`.
- Pruebas automatizadas con `unittest` en `tests/test_sensor_simulador.py`.

### Queda fuera de alcance
- No se modifican `streaming/anomaly_detector.py`, `streaming/raw_to_datalake.py`, `batch/train_model.py`, `batch/batch_daily_processor.py`, `batch/scheduler.py`, `serving/query_api.py`, `main_launcher.py` ni `docker-compose.yml`.
- No se generan anomalías artificiales ni se reentrena el modelo *Isolation Forest*.
- No se instalan dependencias nuevas en `venv` ni se modifican archivos en `data/`.

### Contratos y responsabilidades que se conservan
- Invocación sin opciones (`python data_sources/sensor_simulador.py` o `run_sensor()`): `patient_id="PACIENTE-100"`, `interval_seconds=0.01`, envío continuo (`max_samples=None`), tópico `KAFKA_TOPIC_RAW` (`ecg_raw`).
- Esquema de mensaje JSON: `{"patient_id": str, "ecg_value": float, "timestamp": str (ISO 8601)}`.
- Formato de progreso en stdout cada 100 muestras (`[DATA SOURCE] Enviando segundo #<n> | <m> latidos transmitidos`) consumido por `main_launcher.py` (líneas 296–305).
- Responsabilidad de la capa de origen: solo producir eventos hacia Kafka (no escribe al Data Lake ni a PostgreSQL).

---

## 6. Impacto previsto por vista arquitectónica

- **Vista estática:** cambio menor interno en `data_sources/sensor_simulador.py` (se añade interfaz CLI y funciones auxiliares comprobables) y adición del módulo de pruebas `tests/test_sensor_simulador.py`. No cambian las dependencias entre capas de Lambda.
- **Vista física:** sin cambios; el simulador sigue ejecutándose como proceso Python local en el anfitrión.
- **Vista dinámica:** se agrega validación inicial de argumentos antes de conectar a Kafka, condición de terminación tras `--max-samples`, verificación de confirmación por envío y cierre explícito (`flush`/`close`) con resumen final.

---

## 7. Criterios de aceptación

1. Se pueden emitir eventos para dos pacientes distintos (`PACIENTE-101` y `PACIENTE-202`) mediante `--patient-id` sin editar código.
2. `--max-samples N` detiene el envío al alcanzar exactamente `N` intentos y ejecuta `flush()` y `close()`.
3. Argumentos inválidos (`--max-samples <= 0`, `--interval-seconds < 0`, `--patient-id` vacío, `--topic` vacío) terminan con mensaje claro y código de salida distinto de `0` sin intentar conectarse a Kafka.
4. Ante fallos en el productor, el resumen distingue muestras intentadas, confirmadas y fallidas.
5. Sin argumentos CLI, se mantienen los valores por defecto y el formato de progreso compatible con `main_launcher.py`.
6. La carga de `data/raw/100` funciona tanto desde la raíz del proyecto como desde otra carpeta de trabajo.

---

## 8. Seguimiento de ejecución

- **Implementado:** sí, en `data_sources/sensor_simulador.py` (commit `bfa89057291f79887e7d5145a6c3970a72a48543`), añadiendo parseo/validación CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), resolución segura de `RECORD_PATH` (`resolve_record_path`), conteo separado de muestras intentadas/confirmadas/fallidas, `flush()`/`close()` garantizados en `finally`, manejo limpio de `KeyboardInterrupt` y preservación del contrato con `main_launcher.py`.
- **Verificado:** sí, en Windows 11 (`venv\Scripts\python.exe`, Python `3.12.10`) mediante 14 pruebas automatizadas `unittest` en `tests/test_sensor_simulador.py` (14/14 OK en 3.388 s) y 4 comprobaciones CLI reales (`--help`, `--max-samples 0`, `--interval-seconds -1` fuera de la raíz y ejecución sin Kafka devolviendo `NoBrokersAvailable` con código `1`). Durante la revisión crítica del `diff` se detectaron y corrigieron dos defectos reales en el reporte de `cleanup_ok` / `cleanup_error`. Detalle completo en `docs/laboratorio_llm/PRUEBAS.md`.
- **Faltante / límite:** entrega real hacia un broker Apache Kafka levantado en Docker (`docker-compose up -d`) y validación en macOS/Linux — declarados explícitamente como `NO PROBADO` porque Docker no está instalado en este equipo.
