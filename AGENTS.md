# Acuerdos para el laboratorio con agentes

Estos acuerdos aplican al trabajo de la práctica de Arquitectura de Software sobre el repositorio `lambda-architecture`.

## Contexto

- Leer `docs/laboratorio_llm/CONTEXTO.md` al comenzar cada sesión.
- Comprobar directorio de trabajo, rama, commit y cambios locales existentes (`git status --short`, `git branch --show-current`, `git rev-parse HEAD`).
- Examinar el código y la configuración reales antes de afirmar qué hace el sistema. Si falta información o un servicio no está disponible, marcarlo explícitamente como `PENDIENTE` o `NO PROBADO`.

## Trabajo

- Realizar únicamente la tarea solicitada y conservar los cambios y artefactos locales previos del proyecto (`.env`, `venv/`, `data/raw/`, `data/datalake/`, `batch/mlruns/`, `batch/mlflow.db`).
- Usar el intérprete y terminal confirmados para este proyecto (`venv\Scripts\python.exe` — Python 3.12.10 en Windows PowerShell 5.1).
- Antes de modificar código de aplicación, presentar el plan, el alcance, los archivos afectados y el efecto previsto en las vistas estática, física y dinámica, y esperar confirmación del estudiante/equipo.
- Para cada cambio, explicar su propósito, revisar el `diff` y ejecutar comprobaciones pertinentes. Distinguir resultado esperado, resultado observado e hipótesis.
- Si una prueba no pudo ejecutarse (por ejemplo, por ausencia de Docker, Kafka, PostgreSQL o MLflow activos), declararlo explícitamente. No inventar mediciones ni compatibilidad en sistemas no probados.
- Resolver problemas con cambios acotados; evitar reinstalaciones o actualizaciones masivas de dependencias sin evidencia.
- Conservar responsabilidades, interfaces, contratos y flujos existentes (incluyendo el formato de payload JSON y la salida de consola que parsea `main_launcher.py`) salvo que la mejora acordada autorice explícitamente el cambio.
- No leer, imprimir ni publicar secretos (`.env`), ni hacer `git push`, borrados de datos (`clean_project.py`) o cambios globales del sistema sin solicitud explícita.

## Documentación

- Mantener en `docs/laboratorio_llm/` la evidencia verificable: conexión, contexto, vistas estática/física/dinámica (iniciales y finales), propuesta, pruebas, portabilidad cuando aplique, inicio rápido y `REPORTE_INDIVIDUAL.md`.
- Generar documentos a partir del código y de resultados realmente observados. No atribuir decisiones ni reflexiones personales sin confirmación del autor.
- Al cerrar una sesión, actualizar `docs/laboratorio_llm/CONTEXTO.md` de forma breve con estado, comandos confirmados, límites y siguiente paso concreto.
