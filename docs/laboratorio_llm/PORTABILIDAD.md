# Notas de portabilidad y entorno probado

**Fecha:** 2026-12-07  
**Commit evaluado:** `bfa89057291f79887e7d5145a6c3970a72a48543` (rama `laboratorio-llm`)

## 1. Entorno real probado

- **Sistema operativo:** Microsoft Windows 11 Home Single Language, versión `10.0.26300` (64 bits)
- **Procesador:** AMD Ryzen 7 5700U with Radeon Graphics (AMD64)
- **Terminal / shell:** Windows PowerShell `5.1.26100.9818`
- **Python e intérprete:** `venv\Scripts\python.exe` — Python `3.12.10` (invocado directamente sin requerir cambiar la política global de ejecución de PowerShell `ExecutionPolicy`)
- **Infraestructura de contenedores:** Docker **no disponible** en este equipo (`docker` no está en `PATH` ni existe `Docker Desktop.exe` en `Program Files`).

## 2. Problemas de portabilidad observados y ajustes acotados dentro del Reto A

1. **Dependencia del directorio de trabajo actual (CWD) en `sensor_simulador.py`:**
   - *Observación:* `RECORD_PATH = 'data/raw/100'` y `load_dotenv()` dependían de ejecutar el script estrictamente desde la raíz del proyecto.
   - *Ajuste acotado:* se añadió `PROJECT_ROOT = Path(__file__).resolve().parent.parent`, `load_dotenv(PROJECT_ROOT / ".env")` y `resolve_record_path()` en `data_sources/sensor_simulador.py` para resolver `data/raw/100` respecto a la raíz cuando no existe en el CWD.
   - *Comprobación:* verificado con `test_resolve_record_path_works_from_outside_project_root` (cambiando el CWD a un directorio temporal y leyendo el archivo real `data/raw/100` con `wfdb`) y ejecutando el CLI desde `$env:TEMP`.
2. **Codificación de consola en Windows PowerShell 5.1:**
   - *Observación:* PowerShell 5.1 en Windows puede usar página de códigos CP1252/CP850 al imprimir caracteres UTF-8.
   - *Ajuste acotado:* en `main()` de `data_sources/sensor_simulador.py` se incluyó `sys.stdout.reconfigure(encoding="utf-8", errors="replace")` y lo mismo para `stderr` (siguiendo el patrón existente en `clean_project.py`), sin alterar flujos redirigidos durante `unittest`.
3. **Activación del entorno virtual en PowerShell:**
   - *Observación:* en lugar de modificar políticas globales del sistema operativo, todos los comandos se ejecutan de forma reproducible invocando directamente `.\venv\Scripts\python.exe`.

## 3. Matriz de compatibilidad (sin suposiciones)

| Entorno | Versión | Caso comprobado | Resultado | Evidencia |
|---|---|---|---|---|
| Windows 11 Home Single Language (AMD64) | `10.0.26300` · PowerShell `5.1` · Python `3.12.10` | `unittest` (14 pruebas) + CLI en raíz y `$env:TEMP` | **PASA** | `docs/laboratorio_llm/PRUEBAS.md` |
| Windows 11 con Docker Desktop (Kafka/Postgres/MLflow) | — | Flujo completo con broker Kafka real | **NO PROBADO** | Docker no instalado en el equipo de pruebas |
| Linux (Ubuntu/Debian) | — | Cualquier ejecución | **NO PROBADO** | No se contó con equipo/entorno Linux |
| macOS (Intel / Apple Silicon) | — | Cualquier ejecución | **NO PROBADO** | No se contó con equipo macOS |

**Límite de afirmación:** no se afirma compatibilidad probada en macOS, Linux ni contra contenedores Docker en ejecución. Además, otros módulos que no formaron parte del Reto A (`batch/train_model.py`, `batch/batch_daily_processor.py`, `streaming/raw_to_datalake.py`, `main_launcher.py`) mantienen sus rutas relativas originales sin modificar.
