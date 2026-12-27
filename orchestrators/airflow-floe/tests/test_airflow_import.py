"""The package runs on the installed Airflow, never on a stand-in for it."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SRC = str(Path(__file__).resolve().parents[1] / "src")
sys.path.insert(0, SRC)

from airflow.sdk import BaseOperator

from airflow_floe.operators import FloeRunOperator


class AirflowImportTest(unittest.TestCase):
    def test_the_operator_is_an_airflow_operator(self) -> None:
        self.assertTrue(issubclass(FloeRunOperator, BaseOperator))

    def test_a_broken_airflow_raises_its_own_error(self) -> None:
        with tempfile.TemporaryDirectory() as broken:
            (Path(broken) / "airflow.py").write_text("raise RuntimeError('airflow is broken')")
            result = subprocess.run(
                [sys.executable, "-c", "import airflow_floe"],
                env={**os.environ, "PYTHONPATH": os.pathsep.join((broken, SRC))},
                capture_output=True,
                text=True,
                check=False,
            )
        self.assertIn("RuntimeError: airflow is broken", result.stderr)


if __name__ == "__main__":
    unittest.main()
