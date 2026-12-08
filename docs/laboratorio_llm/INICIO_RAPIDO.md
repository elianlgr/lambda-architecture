# Inicio rápido · verificación y uso del simulador mejorado (Reto A)

**Entorno verificado:** Windows 11 `10.0.26300` (64 bits), Windows PowerShell `5.1`, Python `3.12.10` (`venv\Scripts\python.exe`).

---

## 1. Prerrequisitos

- Repositorio `lambda-architecture` en la rama `laboratorio-llm` (commit de código `bfa89057291f79887e7d5145a6c3970a72a48543` o posterior).
- Entorno virtual `venv` creado con **Python 3.12** e instalación de `requirements.txt` (`wfdb==4.1.2`, `kafka-python-ng==2.2.2`, `python-dotenv`, etc.).
- Dataset clínico MIT-BIH presente en `data/raw/100.dat` y `data/raw/100.hea`.
- *(Opcional solo para demo con broker real)* Docker Desktop activo para levantar `docker-compose up -d`.

## 2. Variables de entorno de ejemplo (sin secretos)

Si todavía no tienes `.env`, copia `.env.example` a `.env` y utiliza valores locales de ejemplo:

```ini
DB_HOST=localhost
DB_PORT=5432
DB_NAME=medical_iot
DB_USER=usuario_ejemplo
DB_PASSWORD=password_ejemplo
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC_RAW=ecg_raw
MLFLOW_URI=http://localhost:5001
```

## 3. Comprobación reproducible hoy (sin requerir Docker)

Desde una terminal PowerShell nueva en la raíz del repositorio (`lambda-architecture`):

### Paso A: ejecutar la suite automatizada (14 pruebas)

```powershell
.\venv\Scripts\python.exe -m unittest discover -s tests -v
```

- **Señal de éxito:** finaliza con `Ran 14 tests in ...s`, `OK` y código de salida `0`.

### Paso B: comprobar ayuda CLI y validación de argumentos

```powershell
.\venv\Scripts\python.exe data_sources/sensor_simulador.py --help
.\venv\Scripts\python.exe data_sources/sensor_simulador.py --max-samples 0
```

- **Señal de éxito:** `--help` muestra `--patient-id`, `--max-samples`, `--interval-seconds` y `--topic` (salida `0`); `--max-samples 0` imprime el error en stderr y sale con código `2` sin intentar conectar a Kafka.

### Paso C: comprobar comportamiento con Kafka apagado

```powershell
.\venv\Scripts\python.exe data_sources/sensor_simulador.py --patient-id PACIENTE-101 --max-samples 3 --interval-seconds 0 --topic ecg_test
```

- **Señal de éxito (sin Kafka):** imprime `Error conectando a Kafka: NoBrokersAvailable` y termina limpio con código de salida `1`.

## 4. Comandos de ejemplo para demo con Apache Kafka activo *(NO PROBADO en este equipo)*

En una máquina con Docker Desktop disponible:

1. Levantar infraestructura desde la raíz del proyecto:
   ```powershell
   docker-compose up -d
   ```
2. Enviar 10 muestras controladas para dos pacientes distintos a un tópico de prueba (para no contaminar `ecg_raw`):
   ```powershell
   .\venv\Scripts\python.exe data_sources/sensor_simulador.py --patient-id PACIENTE-101 --max-samples 10 --interval-seconds 0.1 --topic ecg_test
   .\venv\Scripts\python.exe data_sources/sensor_simulador.py --patient-id PACIENTE-202 --max-samples 10 --interval-seconds 0.1 --topic ecg_test
   ```
3. Mantener el flujo continuo original (compatible con `main_launcher.py`):
   ```powershell
   .\venv\Scripts\python.exe data_sources/sensor_simulador.py
   ```

## 5. Cómo detener y limpiar

- En modo continuo, presiona `Ctrl + C`: el simulador ejecuta `flush()`, `close()` e imprime el resumen final (`intentadas`, `confirmadas`, `fallidas`).
- En modo acotado (`--max-samples N`), el proceso se detiene automáticamente al completar `N` intentos.
- Si levantaste contenedores Docker, detenlos con `docker-compose down`. No ejecutes `clean_project.py` si deseas conservar tus archivos históricos en `data/datalake/`.
