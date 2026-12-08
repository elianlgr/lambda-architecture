# Registro de pruebas y comprobaciones (Reto A · Equipo Vision)

**Autor:** Rogelio Elian Loera Garay (Individual · Equipo Vision)  
**Fecha de ejecución:** 2026-12-07  
**Commit probado:** `bfa89057291f79887e7d5145a6c3970a72a48543` (rama `laboratorio-llm`)  
**Entorno confirmado:** Microsoft Windows 11 Home Single Language `10.0.26300` (64 bits), CPU AMD Ryzen 7 5700U, Windows PowerShell `5.1.26100.9818`, `venv\Scripts\python.exe` (Python `3.12.10`), `wfdb 4.1.2`, `kafka-python-ng 2.2.2`. Sin Docker activo.

---

## 1. Pruebas automatizadas (`unittest`)

**Comando ejecutado desde la raíz del repositorio (`C:\Users\rogel\lambda-architecture`):**

```powershell
.\venv\Scripts\python.exe -m unittest discover -s tests -v
```

**Resultado observado:** `Ran 14 tests in 3.388s` — `OK` (código de salida `0`).

| Caso de prueba (`tests/test_sensor_simulador.py`) | Qué verifica | Tipo | Resultado |
|---|---|---|---|
| `test_parse_args_defaults_preserve_original_behavior` | Sin argumentos conserva `PACIENTE-100`, `max_samples=None`, `interval_seconds=0.01`, `topic=TOPIC_NAME`. | Unitaria | PASA |
| `test_parse_args_accepts_custom_options` | Acepta `--patient-id`, `--max-samples`, `--interval-seconds` y `--topic`. | Unitaria | PASA |
| `test_parse_args_rejects_invalid_values` | Rechaza `--max-samples 0/-3`, `--interval-seconds -0.5/nan/inf`, `--patient-id "   "`, `--topic ""` con salida `2`. | Unitaria | PASA |
| `test_bounded_run_reads_real_mitbih_dataset_and_releases_resources` | Lee el dataset real `data/raw/100` con `wfdb`, envía exactamente 5 muestras con `FakeProducer`, verifica esquema JSON y `flush()`/`close()`. | Unitaria + lectura real WFDB | PASA |
| `test_two_distinct_patients_without_editing_code` | Emite payloads para `PACIENTE-101` y `PACIENTE-202` sin editar el módulo. | Unitaria | PASA |
| `test_distinguishes_attempted_confirmed_and_failed_deliveries` | Inyecta fallos en `send()` y en `future.get()`; comprueba `intentadas=5 \| confirmadas=3 \| fallidas=2` y `status="partial_failure"`. | Unitaria (doble de prueba) | PASA |
| `test_progress_line_preserves_main_launcher_parser_contract` | Emite 100 muestras y valida que el formato `[DATA SOURCE] Enviando segundo #1 \| 100 latidos transmitidos` es parseado exactamente como lo hace `main_launcher.py` (líneas 296–301). | Unitaria (contrato) | PASA |
| `test_resolve_record_path_works_from_outside_project_root` | Cambia `cwd` a un directorio temporal y verifica que `resolve_record_path("data/raw/100")` y `load_signals()` cargan el dataset real. | Unitaria + lectura real WFDB | PASA |
| `test_empty_signals_stops_cleanly_and_closes_producer` | Una fuente de señal vacía no entra en bucle infinito; devuelve `empty_signals` y cierra el productor. | Unitaria | PASA |
| `test_cleanup_failure_is_reported_accurately` | Si `close()` falla, reporta `status="cleanup_error"` y `cleanup_ok=False` (regresión detectada en revisión de diff). | Unitaria | PASA |
| `test_cleanup_failure_during_empty_signals_reflected_in_result` | Si `close()` falla durante `empty_signals`, el diccionario retornado refleja `cleanup_ok=False` (defecto detectado y corregido en revisión de diff). | Unitaria | PASA |
| `test_max_samples_wraps_across_signal_cycles` | Cuando `--max-samples` supera el largo de la señal, reinicia el ciclo y se detiene exactamente en `N`. | Unitaria | PASA |
| `test_keyboard_interrupt_flushes_and_closes_producer` | Ante `KeyboardInterrupt`, ejecuta `flush()`, `close()` y retorna `status="interrupted"`. | Unitaria | PASA |
| `test_cli_subprocess_help_and_invalid_arguments` | Ejecuta el script como subproceso real con `--help` (salida `0`) y `--max-samples 0` (salida `2`). | Subproceso CLI real | PASA |

---

## 2. Comprobaciones manuales por terminal (CLI real)

| Comando | Directorio | Resultado esperado | Resultado observado | Estado |
|---|---|---|---|---|
| `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --help` | Raíz del repo | Muestra ayuda con las 4 banderas y sale con `0` | Mostró `--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`; `EXIT_CODE=0` | PASA |
| `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --max-samples 0` | Raíz del repo | Error claro en stderr y salida `2` sin conectar a Kafka | `sensor_simulador.py: error: --max-samples debe ser un entero mayor o igual a 1.`; `EXIT_CODE=2` | PASA |
| `& "C:\Users\rogel\lambda-architecture\venv\Scripts\python.exe" "C:\Users\rogel\lambda-architecture\data_sources\sensor_simulador.py" --interval-seconds -1` | `$env:TEMP` (fuera de raíz) | Error claro en stderr y salida `2` sin depender del directorio actual | `sensor_simulador.py: error: --interval-seconds debe ser un número finito mayor o igual a 0.`; `EXIT_CODE=2` | PASA |
| `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --patient-id PACIENTE-101 --max-samples 3 --interval-seconds 0 --topic ecg_test` | Raíz del repo (sin Kafka) | Detecta broker no disponible y termina limpio con salida `1` | `[DATA SOURCE] Iniciando simulador de sensor para PACIENTE-101...` -> `Error conectando a Kafka: NoBrokersAvailable`; `EXIT_CODE=1` | PASA |

---

## 3. Pruebas de integración con infraestructura (NO PROBADAS)

| Escenario | Dependencia requerida | Estado | Motivo |
|---|---|---|---|
| Envío real de muestras a un tópico de prueba (`--topic ecg_test`) en Apache Kafka | Docker Desktop + `docker-compose up -d` (`zookeeper`, `kafka`) | **NO PROBADO** | Docker no está instalado en el equipo local (`localhost:9092` cerrado). |
| Flujo extremo a extremo (`sensor_simulador` -> Kafka -> `raw_to_datalake` / `anomaly_detector` -> PostgreSQL -> `query_api`) | Stack completo de `docker-compose.yml` | **NO PROBADO** | Servicios `9092`, `5432`, `5001`, `8000` y `3000` apagados. |
| Arranque gráfico de `main_launcher.py` haciendo clic en *Iniciar Sensor* | Sesión gráfica interactiva + Kafka activo | **NO PROBADO** | Solo se verificó mediante prueba unitaria la compatibilidad exacta del formato de stdout que parsea `main_launcher.py`. |

**Alcance y honestidad de las pruebas:** las 14 pruebas `unittest` con `FakeProducer` demuestran la lógica de parseo, validación, acotamiento, conteo de errores, liberación de recursos y lectura real del archivo MIT-BIH `data/raw/100`, pero **no demuestran entrega real en red contra un broker Apache Kafka**.
