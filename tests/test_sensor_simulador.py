"""Pruebas automatizadas para data_sources/sensor_simulador.py (Reto A).

Usa únicamente la biblioteca estándar unittest y un productor falso para
verificar parseo CLI, validación, límites de muestras, conteo de envíos
intentados/confirmados/fallidos, liberación de recursos y compatibilidad con
main_launcher.py. No prueba entrega real contra un broker Apache Kafka.
"""

import contextlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from data_sources import sensor_simulador as sim


class FakeFuture:
    def __init__(self, error=None):
        self.error = error
        self.get_calls = 0
        self.last_timeout = None

    def get(self, timeout=None):
        self.get_calls += 1
        self.last_timeout = timeout
        if self.error is not None:
            raise self.error
        return {"ok": True}


class FakeProducer:
    def __init__(self, fail_on_send=None, fail_on_future=None, fail_on_close=False):
        self.fail_on_send = set(fail_on_send or ())
        self.fail_on_future = set(fail_on_future or ())
        self.fail_on_close = fail_on_close
        self.sent = []
        self.attempt_counter = 0
        self.flushed = False
        self.closed = False

    def send(self, topic, payload):
        self.attempt_counter += 1
        if self.attempt_counter in self.fail_on_send:
            raise RuntimeError(f"Error simulado en send #{self.attempt_counter}")
        self.sent.append((topic, payload))
        if self.attempt_counter in self.fail_on_future:
            return FakeFuture(
                error=TimeoutError(f"Error simulado en ack #{self.attempt_counter}")
            )
        return FakeFuture()

    def flush(self):
        self.flushed = True

    def close(self):
        if self.fail_on_close:
            raise RuntimeError("Error simulado al cerrar productor")
        self.closed = True


class TestSensorSimulador(unittest.TestCase):
    def test_parse_args_defaults_preserve_original_behavior(self):
        args = sim.parse_args([])
        self.assertEqual(args.patient_id, "PACIENTE-100")
        self.assertIsNone(args.max_samples)
        self.assertEqual(args.interval_seconds, 0.01)
        self.assertEqual(args.topic, sim.TOPIC_NAME)

    def test_parse_args_accepts_custom_options(self):
        args = sim.parse_args(
            [
                "--patient-id",
                "PACIENTE-202",
                "--max-samples",
                "15",
                "--interval-seconds",
                "0.25",
                "--topic",
                "ecg_test",
            ]
        )
        self.assertEqual(args.patient_id, "PACIENTE-202")
        self.assertEqual(args.max_samples, 15)
        self.assertEqual(args.interval_seconds, 0.25)
        self.assertEqual(args.topic, "ecg_test")

    def test_parse_args_rejects_invalid_values(self):
        invalid_cases = [
            ["--max-samples", "0"],
            ["--max-samples", "-3"],
            ["--interval-seconds", "-0.5"],
            ["--interval-seconds", "nan"],
            ["--interval-seconds", "inf"],
            ["--patient-id", "   "],
            ["--topic", ""],
        ]
        for argv in invalid_cases:
            with self.subTest(argv=argv):
                stderr_buf = io.StringIO()
                with contextlib.redirect_stderr(stderr_buf):
                    with self.assertRaises(SystemExit) as ctx:
                        sim.parse_args(argv)
                self.assertEqual(ctx.exception.code, 2)
                self.assertTrue(stderr_buf.getvalue().strip())

    def test_bounded_run_reads_real_mitbih_dataset_and_releases_resources(self):
        producer = FakeProducer()
        sleeps = []
        stdout_buf = io.StringIO()

        with contextlib.redirect_stdout(stdout_buf):
            result = sim.run_sensor(
                patient_id="PACIENTE-101",
                max_samples=5,
                interval_seconds=0.05,
                topic="ecg_test",
                producer=producer,
                sleep_fn=sleeps.append,
            )

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["attempted"], 5)
        self.assertEqual(result["confirmed"], 5)
        self.assertEqual(result["failed"], 0)
        self.assertTrue(result["cleanup_ok"])
        self.assertTrue(producer.flushed)
        self.assertTrue(producer.closed)
        self.assertEqual(len(producer.sent), 5)
        # 5 muestras requieren 4 pausas entre ellas (no duerme tras la última)
        self.assertEqual(sleeps, [0.05, 0.05, 0.05, 0.05])

        for topic, payload in producer.sent:
            self.assertEqual(topic, "ecg_test")
            self.assertEqual(
                set(payload.keys()), {"patient_id", "ecg_value", "timestamp"}
            )
            self.assertEqual(payload["patient_id"], "PACIENTE-101")
            self.assertIsInstance(payload["ecg_value"], float)
            datetime.fromisoformat(payload["timestamp"])

    def test_two_distinct_patients_without_editing_code(self):
        p1 = FakeProducer()
        p2 = FakeProducer()
        with contextlib.redirect_stdout(io.StringIO()):
            r1 = sim.run_sensor(
                patient_id="PACIENTE-101",
                max_samples=3,
                interval_seconds=0,
                topic="ecg_test",
                producer=p1,
                signals=[0.1, 0.2, 0.3],
            )
            r2 = sim.run_sensor(
                patient_id="PACIENTE-202",
                max_samples=3,
                interval_seconds=0,
                topic="ecg_test",
                producer=p2,
                signals=[0.4, 0.5, 0.6],
            )

        self.assertEqual(r1["confirmed"], 3)
        self.assertEqual(r2["confirmed"], 3)
        self.assertTrue(all(msg["patient_id"] == "PACIENTE-101" for _, msg in p1.sent))
        self.assertTrue(all(msg["patient_id"] == "PACIENTE-202" for _, msg in p2.sent))

    def test_distinguishes_attempted_confirmed_and_failed_deliveries(self):
        producer = FakeProducer(fail_on_send={2}, fail_on_future={4})
        stdout_buf = io.StringIO()

        with contextlib.redirect_stdout(stdout_buf):
            result = sim.run_sensor(
                patient_id="PACIENTE-ERR",
                max_samples=5,
                interval_seconds=0,
                topic="ecg_test",
                producer=producer,
                signals=[0.1, 0.2, 0.3, 0.4, 0.5],
            )

        self.assertEqual(result["status"], "partial_failure")
        self.assertEqual(result["attempted"], 5)
        self.assertEqual(result["confirmed"], 3)
        self.assertEqual(result["failed"], 2)
        self.assertTrue(producer.flushed)
        self.assertTrue(producer.closed)
        output = stdout_buf.getvalue()
        self.assertIn("intentadas=5 | confirmadas=3 | fallidas=2", output)

    def test_progress_line_preserves_main_launcher_parser_contract(self):
        producer = FakeProducer()
        stdout_buf = io.StringIO()

        with contextlib.redirect_stdout(stdout_buf):
            result = sim.run_sensor(
                patient_id="PACIENTE-100",
                max_samples=100,
                interval_seconds=0,
                producer=producer,
                signals=[0.15] * 100,
            )

        self.assertEqual(result["confirmed"], 100)
        lines = stdout_buf.getvalue().splitlines()
        progress_lines = [line for line in lines if "Enviando segundo" in line]
        self.assertEqual(len(progress_lines), 1)

        # Replica exacta del parser de main_launcher.py líneas 296-301
        parts = progress_lines[0].split("|")
        self.assertGreater(len(parts), 1)
        self.assertIn("latidos transmitidos", parts[1])
        parsed_count = int(parts[1].replace("latidos transmitidos", "").strip())
        self.assertEqual(parsed_count, 100)

    def test_resolve_record_path_works_from_outside_project_root(self):
        original_cwd = os.getcwd()
        with tempfile.TemporaryDirectory() as tmpdir:
            try:
                os.chdir(tmpdir)
                resolved = sim.resolve_record_path("data/raw/100")
                self.assertTrue(Path(f"{resolved}.hea").exists())
                with contextlib.redirect_stdout(io.StringIO()):
                    signals = sim.load_signals("data/raw/100")
                self.assertGreater(len(signals), 0)
            finally:
                os.chdir(original_cwd)

    def test_empty_signals_stops_cleanly_and_closes_producer(self):
        producer = FakeProducer()
        with contextlib.redirect_stdout(io.StringIO()):
            result = sim.run_sensor(
                patient_id="PACIENTE-EMPTY",
                max_samples=5,
                interval_seconds=0,
                producer=producer,
                signals=[],
            )
        self.assertEqual(result["status"], "empty_signals")
        self.assertEqual(result["attempted"], 0)
        self.assertTrue(producer.flushed)
        self.assertTrue(producer.closed)

    def test_cleanup_failure_is_reported_accurately(self):
        producer = FakeProducer(fail_on_close=True)
        with contextlib.redirect_stdout(io.StringIO()):
            result = sim.run_sensor(
                patient_id="PACIENTE-CLOSE",
                max_samples=2,
                interval_seconds=0,
                producer=producer,
                signals=[0.1, 0.2],
            )
        self.assertEqual(result["status"], "cleanup_error")
        self.assertEqual(result["confirmed"], 2)
        self.assertFalse(result["cleanup_ok"])
        self.assertTrue(producer.flushed)

    def test_cleanup_failure_during_empty_signals_reflected_in_result(self):
        producer = FakeProducer(fail_on_close=True)
        with contextlib.redirect_stdout(io.StringIO()):
            result = sim.run_sensor(
                patient_id="PACIENTE-EMPTY-ERR",
                max_samples=2,
                interval_seconds=0,
                producer=producer,
                signals=[],
            )
        self.assertEqual(result["status"], "empty_signals")
        self.assertFalse(result["cleanup_ok"])

    def test_max_samples_wraps_across_signal_cycles(self):
        producer = FakeProducer()
        with contextlib.redirect_stdout(io.StringIO()):
            result = sim.run_sensor(
                patient_id="PACIENTE-WRAP",
                max_samples=5,
                interval_seconds=0,
                producer=producer,
                signals=[1.0, 2.0],
            )
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["confirmed"], 5)
        self.assertEqual(
            [msg["ecg_value"] for _, msg in producer.sent],
            [1.0, 2.0, 1.0, 2.0, 1.0],
        )

    def test_keyboard_interrupt_flushes_and_closes_producer(self):
        producer = FakeProducer()

        def interrupt_on_sleep(_seconds):
            raise KeyboardInterrupt()

        with contextlib.redirect_stdout(io.StringIO()):
            result = sim.run_sensor(
                patient_id="PACIENTE-INT",
                max_samples=None,
                interval_seconds=0.01,
                producer=producer,
                signals=[0.5, 0.6],
                sleep_fn=interrupt_on_sleep,
            )
        self.assertEqual(result["status"], "interrupted")
        self.assertEqual(result["confirmed"], 1)
        self.assertTrue(result["cleanup_ok"])
        self.assertTrue(producer.flushed)
        self.assertTrue(producer.closed)

    def test_cli_subprocess_help_and_invalid_arguments(self):
        script = str(PROJECT_ROOT / "data_sources" / "sensor_simulador.py")

        help_proc = subprocess.run(
            [sys.executable, script, "--help"],
            capture_output=True,
            text=True,
            cwd=str(PROJECT_ROOT),
        )
        self.assertEqual(help_proc.returncode, 0)
        self.assertIn("--patient-id", help_proc.stdout)
        self.assertIn("--max-samples", help_proc.stdout)
        self.assertIn("--interval-seconds", help_proc.stdout)
        self.assertIn("--topic", help_proc.stdout)

        bad_proc = subprocess.run(
            [sys.executable, script, "--max-samples", "0"],
            capture_output=True,
            text=True,
            cwd=str(PROJECT_ROOT),
        )
        self.assertEqual(bad_proc.returncode, 2)
        self.assertIn("--max-samples", bad_proc.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
