"""
=========================================================
FUENTE DE DATOS: SENSOR SIMULADOR (DATA SOURCE)
=========================================================
Este módulo representa el origen de los datos en la arquitectura Lambda.

- Actúa como un generador de flujo continuo o acotado de datos (Data Stream),
  simulando el comportamiento de sensores de monitoreo cardíaco reales.
- Permite configurar paciente, límite de muestras, intervalo y tópico desde
  la línea de comandos sin editar el código fuente, conservando el
  comportamiento continuo por defecto cuando no se pasan opciones.
"""

import argparse
import json
import math
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import wfdb
from dotenv import load_dotenv
from kafka import KafkaProducer

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")
load_dotenv()

# --- CONFIGURACIÓN ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
RECORD_PATH = "data/raw/100"

DEFAULT_PATIENT_ID = "PACIENTE-100"
DEFAULT_INTERVAL_SECONDS = 0.01
DEFAULT_SEND_TIMEOUT_SECONDS = 10.0


def validate_config(
    patient_id,
    max_samples=None,
    interval_seconds=DEFAULT_INTERVAL_SECONDS,
    topic=TOPIC_NAME,
    send_timeout=DEFAULT_SEND_TIMEOUT_SECONDS,
):
    """Valida los parámetros de ejecución antes de abrir recursos externos."""
    if not isinstance(patient_id, str) or not patient_id.strip():
        raise ValueError("--patient-id debe ser una cadena no vacía.")

    if max_samples is not None:
        if (
            isinstance(max_samples, bool)
            or not isinstance(max_samples, int)
            or max_samples < 1
        ):
            raise ValueError("--max-samples debe ser un entero mayor o igual a 1.")

    if (
        isinstance(interval_seconds, bool)
        or not isinstance(interval_seconds, (int, float))
        or not math.isfinite(interval_seconds)
        or interval_seconds < 0
    ):
        raise ValueError(
            "--interval-seconds debe ser un número finito mayor o igual a 0."
        )

    if not isinstance(topic, str) or not topic.strip():
        raise ValueError("--topic debe ser una cadena no vacía.")

    if (
        isinstance(send_timeout, bool)
        or not isinstance(send_timeout, (int, float))
        or not math.isfinite(send_timeout)
        or send_timeout <= 0
    ):
        raise ValueError("send_timeout debe ser un número finito mayor que 0.")

    return {
        "patient_id": patient_id.strip(),
        "max_samples": max_samples,
        "interval_seconds": float(interval_seconds),
        "topic": topic.strip(),
        "send_timeout": float(send_timeout),
    }


def build_arg_parser():
    """Construye el parser de argumentos CLI del simulador."""
    parser = argparse.ArgumentParser(
        description=(
            "Simulador de sensor ECG para la Arquitectura Lambda. "
            "Sin argumentos conserva el envío continuo para PACIENTE-100."
        )
    )
    parser.add_argument(
        "--patient-id",
        default=DEFAULT_PATIENT_ID,
        help=f"Identificador del paciente (por defecto: {DEFAULT_PATIENT_ID}).",
    )
    parser.add_argument(
        "--max-samples",
        type=int,
        default=None,
        help="Número máximo de muestras a intentar enviar (omitir para flujo continuo).",
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=DEFAULT_INTERVAL_SECONDS,
        help=(
            "Pausa en segundos entre muestras "
            f"(por defecto: {DEFAULT_INTERVAL_SECONDS})."
        ),
    )
    parser.add_argument(
        "--topic",
        default=TOPIC_NAME,
        help=(
            "Tópico de Kafka destino. Útil para pruebas aisladas "
            f"(por defecto: {TOPIC_NAME})."
        ),
    )
    return parser


def parse_args(argv=None):
    """Parsea y valida argumentos de línea de comandos."""
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        validated = validate_config(
            patient_id=args.patient_id,
            max_samples=args.max_samples,
            interval_seconds=args.interval_seconds,
            topic=args.topic,
        )
    except ValueError as exc:
        parser.error(str(exc))

    args.patient_id = validated["patient_id"]
    args.max_samples = validated["max_samples"]
    args.interval_seconds = validated["interval_seconds"]
    args.topic = validated["topic"]
    return args


def resolve_record_path(record_path=RECORD_PATH):
    """Resuelve la ruta del registro WFDB respecto al CWD o a la raíz del proyecto."""
    candidate = Path(record_path)
    if candidate.is_absolute():
        return str(candidate)

    if Path(f"{candidate}.hea").exists() or candidate.exists():
        return str(candidate)

    project_candidate = PROJECT_ROOT / candidate
    if Path(f"{project_candidate}.hea").exists() or project_candidate.exists():
        return str(project_candidate)

    return str(candidate)


def load_signals(record_path=RECORD_PATH):
    """Carga el canal 0 del registro clínico MIT-BIH usando WFDB."""
    resolved_path = resolve_record_path(record_path)
    print(f"Cargando dataset clínico desde: {resolved_path}")
    record = wfdb.rdrecord(resolved_path)
    return record.p_signal[:, 0]  # Extraer primera derivación (Canal 1)


def create_kafka_producer(broker=KAFKA_BROKER):
    """Crea un productor de Kafka con serialización JSON UTF-8."""
    return KafkaProducer(
        bootstrap_servers=[broker],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def run_sensor(
    patient_id=DEFAULT_PATIENT_ID,
    max_samples=None,
    interval_seconds=DEFAULT_INTERVAL_SECONDS,
    topic=TOPIC_NAME,
    record_path=RECORD_PATH,
    broker=KAFKA_BROKER,
    producer=None,
    signals=None,
    send_timeout=DEFAULT_SEND_TIMEOUT_SECONDS,
    sleep_fn=time.sleep,
):
    """Ejecuta el simulador de sensor ECG en modo continuo o acotado."""
    cfg = validate_config(
        patient_id=patient_id,
        max_samples=max_samples,
        interval_seconds=interval_seconds,
        topic=topic,
        send_timeout=send_timeout,
    )
    patient_id = cfg["patient_id"]
    max_samples = cfg["max_samples"]
    interval_seconds = cfg["interval_seconds"]
    topic = cfg["topic"]
    send_timeout = cfg["send_timeout"]

    print(f"[DATA SOURCE] Iniciando simulador de sensor para {patient_id}...")

    # 1. Conexión al Bus de Mensajes (Kafka)
    active_producer = producer
    if active_producer is None:
        try:
            active_producer = create_kafka_producer(broker=broker)
            print(f"Conectado al broker en {broker} (tópico: {topic}).")
        except Exception as exc:
            print(f"Error conectando a Kafka: {exc}")
            return {
                "status": "connection_error",
                "patient_id": patient_id,
                "topic": topic,
                "attempted": 0,
                "confirmed": 0,
                "failed": 0,
                "cleanup_ok": True,
            }
    else:
        print(f"Usando productor inyectado (tópico: {topic}).")

    attempted = 0
    confirmed = 0
    failed = 0
    second_count = 0
    interrupted = False
    cleanup_ok = True
    status = "ok"

    try:
        # 2. Lectura de la fuente de la verdad (Dataset Físico)
        signal_values = None
        if signals is None:
            try:
                signal_values = load_signals(record_path)
            except Exception as exc:
                print(f"Error leyendo archivo MIT-BIH: {exc}")
                status = "read_error"
        else:
            signal_values = list(signals)

        if status == "ok" and len(signal_values) == 0:
            print(
                "Error: la fuente de señal ECG está vacía; no hay muestras para enviar."
            )
            status = "empty_signals"

        if status == "ok":
            if max_samples is None:
                print("Iniciando transmisión de telemetría ininterrumpida...")
            else:
                print(
                    f"Iniciando transmisión acotada ({max_samples} muestras, "
                    f"intervalo={interval_seconds}s)..."
                )

            # 3. Generación de Flujo (Continuo o Acotado)
            completed_bounded = False
            while True:
                for value in signal_values:
                    payload = {
                        "patient_id": patient_id,
                        "ecg_value": float(value),
                        "timestamp": datetime.now().isoformat(),
                    }

                    attempted += 1
                    try:
                        future = active_producer.send(topic, payload)
                        if future is not None and hasattr(future, "get"):
                            future.get(timeout=send_timeout)
                        confirmed += 1
                    except Exception as exc:
                        failed += 1
                        print(
                            f"[DATA SOURCE] Error enviando muestra #{attempted}: {exc}"
                        )

                    # Reporte cada 100 muestras (contrato conservado para main_launcher.py)
                    if attempted % 100 == 0:
                        second_count += 1
                        print(
                            f"[DATA SOURCE] Enviando segundo #{second_count} | "
                            f"{confirmed} latidos transmitidos"
                        )

                    if max_samples is not None and attempted >= max_samples:
                        completed_bounded = True
                        break

                    if interval_seconds > 0:
                        sleep_fn(interval_seconds)

                if completed_bounded:
                    break

                # Al terminar el archivo, el bucle reinicia para mantener vivo el flujo continuo
                print(
                    "[DATA SOURCE] Fin del archivo. Reiniciando ciclo de transmisión..."
                )

    except KeyboardInterrupt:
        interrupted = True
        print("\n[DATA SOURCE] Transmisión detenida manualmente por el usuario.")
    finally:
        if active_producer is not None:
            if hasattr(active_producer, "flush"):
                try:
                    active_producer.flush()
                except Exception as exc:
                    cleanup_ok = False
                    print(f"[DATA SOURCE] Error al vaciar buffer (flush): {exc}")
            if hasattr(active_producer, "close"):
                try:
                    active_producer.close()
                except Exception as exc:
                    cleanup_ok = False
                    print(f"[DATA SOURCE] Error al cerrar productor: {exc}")

        print(
            f"[DATA SOURCE] Resumen final ({patient_id}, tópico={topic}): "
            f"intentadas={attempted} | confirmadas={confirmed} | fallidas={failed}"
        )

    if status == "ok":
        if failed > 0:
            status = "partial_failure" if confirmed > 0 else "send_error"
        elif not cleanup_ok:
            status = "cleanup_error"
        elif interrupted:
            status = "interrupted"

    return {
        "status": status,
        "patient_id": patient_id,
        "topic": topic,
        "attempted": attempted,
        "confirmed": confirmed,
        "failed": failed,
        "cleanup_ok": cleanup_ok,
    }


def main(argv=None):
    """Punto de entrada CLI con códigos de salida verificables."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    args = parse_args(argv)
    result = run_sensor(
        patient_id=args.patient_id,
        max_samples=args.max_samples,
        interval_seconds=args.interval_seconds,
        topic=args.topic,
    )
    if result["status"] in ("ok", "interrupted") and result["cleanup_ok"]:
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
