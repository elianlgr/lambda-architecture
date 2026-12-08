# Contexto del laboratorio Lambda

## Proyecto y entorno

| Dato | Valor confirmado |
|---|---|
| Repositorio, rama y commit evaluado | `lambda-architecture` (fork público `https://github.com/elianlgr/lambda-architecture`, upstream `origin`: `https://github.com/jrruiz68/lambda-architecture.git`), rama `laboratorio-llm` (base `master` en `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`; código y pruebas en `bfa89057291f79887e7d5145a6c3970a72a48543`) |
| Cambios locales que debemos conservar | Artefactos locales ignorados por `.gitignore` conservados intactos: `.env` (no leído), `venv/`, `data/raw/100.{atr,dat,hea,xws}`, `data/datalake/2026-11-05/raw_ecg.jsonl` (362,441 líneas), `batch/mlflow.db` y `batch/mlruns/`. |
| SO y versión; arquitectura CPU | Microsoft Windows 11 Home Single Language, versión `10.0.26300` (64 bits); AMD Ryzen 7 5700U with Radeon Graphics (AMD64) |
| Terminal y shell | Windows PowerShell `5.1.26100.9818` en anfitrión local |
| Python, intérprete y entorno virtual | `venv\Scripts\python.exe` — Python `3.12.10` (AMD64). Paquetes confirmados: `fastapi 0.162.0`, `uvicorn 0.54.0`, `psycopg2-binary 2.9.13`, `kafka-python-ng 2.2.2`, `wfdb 4.1.2`, `pandas 2.3.3`, `numpy 2.5.4`, `scikit-learn 1.9.1`, `mlflow 3.18.0`, `python-dotenv 1.2.4`. (`pytest` y `httpx` no instalados; se usó `unittest` estándar). |
| Docker/Compose, WSL o VM | `docker` no disponible en `PATH` ni en `Program Files`. Puertos `9092`, `5432`, `5001`, `8000` y `3000` cerrados. |
| Capacidad del agente | Lectura, edición y ejecución local en PowerShell comprobadas (`docs/laboratorio_llm/CONEXION.md`). |

## Estado actual

- **Funciona:** lectura real del dataset MIT-BIH `data/raw/100` con `wfdb`, CLI parametrizable y acotada en `data_sources/sensor_simulador.py` (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), resolución de `RECORD_PATH` desde cualquier directorio, conteo intentadas/confirmadas/fallidas, liberación `flush`/`close` y 14 pruebas `unittest` (`14/14 OK`).
- **Ajustes realizados:** implementación del **Reto A** en `data_sources/sensor_simulador.py`, corrección de 2 defectos detectados en la revisión del `diff`, creación de `tests/test_sensor_simulador.py` y documentación completa en `docs/laboratorio_llm/` (ver `PORTABILIDAD.md` y `PROPUESTA.md`).
- **Pruebas ejecutadas:** `.\venv\Scripts\python.exe -m unittest discover -s tests -v` (`Ran 14 tests in 3.388s — OK`) + 4 comprobaciones CLI manuales (`--help`, `--max-samples 0`, `--interval-seconds -1` en `$env:TEMP` y fallo controlado `NoBrokersAvailable` sin Kafka). Detalle en `docs/laboratorio_llm/PRUEBAS.md`.
- **Efectos en las vistas:** vista estática actualizada (helpers CLI + módulo de pruebas); vista física sin cambios; vista dinámica actualizada con validación previa, límite de muestras, verificación de entrega y cierre explícito (`docs/laboratorio_llm/ARQUITECTURA.md`).
- **Decisión de mejora:** **Reto A** confirmado e implementado por Rogelio Elian Loera Garay (Individual · Equipo Vision).
- **Pendientes o límites:** integración contra Apache Kafka/PostgreSQL/MLflow reales en Docker (`NO PROBADO` por falta de Docker en este equipo); revisión personal final de Rogelio sobre la Sección 7 de `REPORTE_INDIVIDUAL.md` y decisión de publicación/entrega (sin `git push` automático).

## Comandos confirmados

| Acción | Directorio y terminal | Comando | Resultado |
|---|---|---|---|
| Ejecutar suite `unittest` | Raíz del repo, PowerShell 5.1 | `.\venv\Scripts\python.exe -m unittest discover -s tests -v` | `Ran 14 tests in 3.388s` — `OK` (exit `0`) |
| Verificar ayuda CLI | Raíz del repo, PowerShell 5.1 | `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --help` | Muestra las 4 opciones (exit `0`) |
| Verificar rechazo de argumento inválido | Raíz del repo, PowerShell 5.1 | `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --max-samples 0` | Error en stderr sin abrir Kafka (exit `2`) |
| Verificar CLI fuera de la raíz | `$env:TEMP`, PowerShell 5.1 | `& "C:\Users\rogel\lambda-architecture\venv\Scripts\python.exe" "C:\Users\rogel\lambda-architecture\data_sources\sensor_simulador.py" --interval-seconds -1` | Error en stderr (exit `2`) |
| Verificar comportamiento sin Kafka | Raíz del repo, PowerShell 5.1 | `.\venv\Scripts\python.exe data_sources/sensor_simulador.py --patient-id PACIENTE-101 --max-samples 3 --interval-seconds 0 --topic ecg_test` | `NoBrokersAvailable` controlado (exit `1`) |

## Continuación

**Siguiente tarea:** revisión personal por Rogelio Elian Loera Garay de `docs/laboratorio_llm/REPORTE_INDIVIDUAL.md` (especialmente la Sección 7) y empaquetado/publicación en su fork o plataforma de entrega según indique la docente.  
**Resultado esperado:** entrega verificada y defendible individualmente.  
**Última actualización:** 2026-12-07 (cierre de documentación e implementación Reto A; pendiente revisión personal final de Rogelio).
