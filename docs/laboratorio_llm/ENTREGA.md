# Índice de entrega · Laboratorio Lambda con LLM

**Estudiante:** Rogelio Elian Loera Garay  
**Modalidad / Equipo:** Individual · Equipo Vision  
**Fecha de entrega:** 2026-12-07  
**Rama de trabajo:** `laboratorio-llm` en fork público `https://github.com/elianlgr/lambda-architecture` (creada desde `master` en commit `a2ca3352d23c54177fd803e36bf2fa8d7bb72abf`)  
**Commit de implementación y pruebas:** `bfa89057291f79887e7d5145a6c3970a72a48543`

## Resumen breve

Se implementó y probó el **Reto A** sobre `data_sources/sensor_simulador.py`: soporte de argumentos CLI (`--patient-id`, `--max-samples`, `--interval-seconds`, `--topic`), validación previa de valores, conteo separado de muestras intentadas/confirmadas/fallidas, liberación garantizada del productor (`flush`/`close`), resolución de `RECORD_PATH` independiente del directorio actual y 14 pruebas automatizadas con `unittest` (`14/14 OK`). Se conservaron intactos el comportamiento por defecto, el esquema JSON de mensajes, el formato de salida esperado por `main_launcher.py` y todos los datos locales previos. Se declara explícitamente que la integración contra Kafka/PostgreSQL/MLflow en Docker no fue probada porque Docker no está instalado en este equipo.

## Enlaces a entregables y evidencia

### Entregables principales
- [Reporte individual final](./REPORTE_INDIVIDUAL.md) *(punto de entrada principal)*
- [Avance inicial y propuesta](./AVANCE_SABADO.md)

### Código y pruebas
- [Módulo modificado: `data_sources/sensor_simulador.py`](../../data_sources/sensor_simulador.py)
- [Suite de pruebas: `tests/test_sensor_simulador.py`](../../tests/test_sensor_simulador.py)

### Documentación de respaldo del laboratorio
- [Acuerdos del agente (`AGENTS.md`)](../../AGENTS.md)
- [Verificación de conexión y capacidades](./CONEXION.md)
- [Contexto actualizado del proyecto](./CONTEXTO.md)
- [Arquitectura final (vistas estática, física y dinámica)](./ARQUITECTURA.md)
- [Propuesta de mejora y criterios de aceptación](./PROPUESTA.md)
- [Registro detallado de pruebas](./PRUEBAS.md)
- [Notas de portabilidad y matriz de entornos](./PORTABILIDAD.md)
- [Guía de inicio rápido y reproducción](./INICIO_RAPIDO.md)
