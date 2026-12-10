import unittest
from datetime import datetime, timezone
from pathlib import Path

from notebooks._incremental_utils import (
    bcb_months_to_process,
    ibge_years_to_process,
    sha256_hex,
)


class IncrementalPlanningTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 10, tzinfo=timezone.utc)
        self.recent = datetime(2026, 12, 1, tzinfo=timezone.utc).isoformat()
        self.old = datetime(2025, 1, 1, tzinfo=timezone.utc).isoformat()

    def test_ibge_processes_only_new_or_due_years(self):
        checkpoints = {
            "2024": {
                "status": "success",
                "last_reconciled_at": self.recent,
            },
            "2025": {
                "status": "success",
                "last_reconciled_at": self.old,
            },
            "2026": {
                "status": "failed",
                "last_reconciled_at": self.recent,
            },
        }
        self.assertEqual(
            ibge_years_to_process(2024, 2026, checkpoints, self.now, 365),
            [2025, 2026],
        )

    def test_ibge_manual_year_and_full_reconciliation(self):
        checkpoints = {
            str(year): {
                "status": "success",
                "last_reconciled_at": self.recent,
            }
            for year in range(2024, 2027)
        }
        self.assertEqual(
            ibge_years_to_process(
                2024, 2026, checkpoints, self.now, 365, requested_year="2024"
            ),
            [2024],
        )
        self.assertEqual(
            ibge_years_to_process(
                2024, 2026, checkpoints, self.now, 365, full_reconcile=True
            ),
            [2024, 2025, 2026],
        )

    def test_bcb_rechecks_lookback_and_old_reconciliation_periods(self):
        checkpoints = {
            f"2026-{month:02d}": {
                "status": "success",
                "last_reconciled_at": self.recent,
            }
            for month in range(1, 13)
        }
        checkpoints.update({
            f"2025-{month:02d}": {
                "status": "success",
                "last_reconciled_at": self.recent,
            }
            for month in range(1, 13)
        })
        checkpoints["2025-01"] = {
            "status": "success",
            "last_reconciled_at": self.old,
        }
        checkpoints["2026-04"] = {
            "status": "failed",
            "last_reconciled_at": self.recent,
        }
        self.assertEqual(
            bcb_months_to_process(
                2025, 1, 2026, 12, checkpoints, self.now, 2, 365
            ),
            [(2025, 1), (2026, 4), (2026, 11), (2026, 12)],
        )

    def test_bcb_supports_manual_period_and_validates_bounds(self):
        self.assertEqual(
            bcb_months_to_process(
                2025, 1, 2026, 12, {}, self.now, 2, 365,
                requested_period="2025-03",
            ),
            [(2025, 3)],
        )
        with self.assertRaises(ValueError):
            bcb_months_to_process(
                2025, 1, 2026, 12, {}, self.now, 2, 365,
                requested_period="2024-12",
            )

    def test_sha256_is_content_based(self):
        self.assertEqual(sha256_hex(b"payload"), sha256_hex(b"payload"))
        self.assertNotEqual(sha256_hex(b"payload"), sha256_hex(b"revised"))

    def test_notebooks_do_not_use_unsupported_add_columns_if_not_exists(self):
        repository_root = Path(__file__).resolve().parents[1]
        for notebook in (
            "notebooks/01_bronze_ingestao.py",
            "notebooks/02_silver.py",
        ):
            source = (repository_root / notebook).read_text(encoding="utf-8")
            self.assertNotIn("ADD COLUMNS IF NOT EXISTS", source)

    def test_gold_python_cells_compile_independently(self):
        repository_root = Path(__file__).resolve().parents[1]
        source = (
            repository_root / "notebooks/03_gold.py"
        ).read_text(encoding="utf-8")
        for index, cell in enumerate(source.split("# COMMAND ----------")):
            python_source = "\n".join(
                line for line in cell.splitlines()
                if not line.startswith("# MAGIC")
            )
            if python_source.strip():
                compile(python_source, f"03_gold.py cell {index}", "exec")


if __name__ == "__main__":
    unittest.main()
