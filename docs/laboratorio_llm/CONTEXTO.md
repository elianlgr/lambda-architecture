# Contexto del laboratorio Lambda

## Proyecto y entorno

| Dato | Valor confirmado |
|---|---|
| Repositorio, rama y commit evaluado | `lambda-architecture` (`origin`: `https://github.com/jrruiz68/lambda-architecture.git`), rama `laboratorio-llm` creada desde `master` en commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` |
| Cambios locales que debemos conservar | Ningún archivo rastreado modificado (`git status --short` vacío al inicio). Artefactos locales ignorados por `.gitignore` a conservar intactos: `.env` (no leído), `venv/`, `data/raw/100.{atr,dat,hea,xws}`, `data/datalake/2026-11-05/raw_ecg.jsonl` (362,441 líneas), `batch/mlflow.db` y `batch/mlruns/`. |
| SO y versión; arquitectura CPU | Microsoft Windows 11 Home Single Language, versión `10.0.26300` (64 bits); AMD Ryzen 7 5700U with Radeon Graphics (AMD64) |
| Terminal y shell | Windows PowerShell `5.1.26100.9818` en anfitrión local (sin WSL ni contenedor remoto) |
| Python, intérprete y entorno virtual | `venv\Scripts\python.exe` — Python `3.12.10` (AMD64). Paquetes confirmados: `fastapi 0.162.0`, `uvicorn 0.54.0`, `starlette 1.10.0`, `psycopg2-binary 2.9.13`, `kafka-python-ng 2.2.2`, `wfdb 4.1.2`, `pandas 2.3.3`, `numpy 2.5.4`, `scikit-learn 1.9.1`, `mlflow 3.18.0`, `python-dotenv 1.2.4`. (`pytest` y `httpx`: `NOT_INSTALLED`; `unittest` estándar disponible). |
| Docker/Compose, WSL o VM | `docker` no encontrado en `PATH`; `C:\Program Files\Docker\Docker\Docker Desktop.exe` no existe. Puertos `9092`, `5432`, `5001`, `8000` y `3000` cerrados al momento de la inspección. |
| Capacidad del agente | Lectura, escritura y ejecución local en PowerShell comprobadas (ver `docs/laboratorio_llm/CONEXION.md`). Sin acceso a servicios Docker/BD/Kafka activos en este entorno. |

## Estado actual

- **Funciona:** lectura del repositorio, inspección completa del código fuente, lectura real del dataset `data/raw/100` con `wfdb` (650,000 muestras, canales `MLII` y `V5`, 360 Hz) e inspección del archivo real `data/datalake/2026-11-05/raw_ecg.jsonl` (362,441 registros JSONL con campos `patient_id`, `ecg_value`, `timestamp`).
- **Ajustes realizados:** ninguno en código de aplicación todavía. Solo se creó la rama `laboratorio-llm` y la documentación base (`AGENTS.md`, `CONEXION.md`, `CONTEXTO.md`, `ARQUITECTURA.md`, `AVANCE_SABADO.md`).
- **Pruebas ejecutadas:** `PENDIENTE` (se ejecutarán tras confirmar la mejora elegida y aprobar el plan de edición).
- **Efectos en las vistas:** vistas inicial/antes del cambio documentadas en `docs/laboratorio_llm/ARQUITECTURA.md` y `docs/laboratorio_llm/AVANCE_SABADO.md`; sin modificaciones de código aún.
- **Decisión de mejora:** `PENDIENTE` de confirmación del estudiante entre las opciones propuestas en `AVANCE_SABADO.md` (se recomienda **Reto A**: control CLI y envío acotado en `data_sources/sensor_simulador.py`).
- **Pendientes o límites:** Docker y los servicios de infraestructura (Kafka, Zookeeper, PostgreSQL, MLflow, Grafana) no están activos en el equipo actual; las pruebas de integración contra infraestructura real quedan declaradas como no probables sin levantar Docker, por lo que las comprobaciones automatizadas usarán ejecución real de lectura/lógica y dobles de prueba (*fakes/mocks*) claramente delimitados.

## Comandos confirmados

| Acción | Directorio y terminal | Comando | Resultado |
|---|---|---|---|
| Verificar estado Git | Raíz del repo, PowerShell 5.1 | `git status --short; git branch --show-current; git rev-parse HEAD` | Árbol limpio, `master` -> `laboratorio-llm`, `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf` |
| Verificar intérprete Python | Raíz del repo, PowerShell 5.1 | `.\venv\Scripts\python.exe -c "import sys; print(sys.executable); print(sys.version)"` | Python `3.12.10` en `venv\Scripts\python.exe` |
| Verificar puertos locales | Raíz del repo, PowerShell 5.1 | Sonda socket TCP Python a `127.0.0.1` puertos `9092, 5432, 5001, 8000, 3000` (timeout 0.3s) | Todos `CLOSED (TimeoutError)` |
| Verificar dataset MIT-BIH y Data Lake | Raíz del repo, PowerShell 5.1 | Lectura Python con `wfdb.rdrecord("data/raw/100")` y conteo de `data/datalake/2026-11-05/raw_ecg.jsonl` | `fs=360`, `shape=(650000, 2)`, `sig_name=['MLII', 'V5']`; `362441` líneas JSONL |

## Continuación

**Siguiente tarea:** confirmar la mejora acotada elegida (Reto A, Reto B o Reto C) y los datos personales del estudiante, aprobar el plan de archivos a modificar e implementar la mejora con pruebas reales.  
**Resultado esperado:** código actualizado en pasos pequeños, suite `unittest` pasando y evidencia registrada en `PRUEBAS.md`, `PROPUESTA.md` y `REPORTE_INDIVIDUAL.md`.  
**Última actualización:** 2026-12-07 (borrador generado con datos observados; pendiente confirmación del estudiante).
