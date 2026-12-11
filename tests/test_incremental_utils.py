import unittest
from datetime import datetime, timezone
from pathlib import Path

from notebooks._incremental_utils import (
    bcb_fallback_end_date,
    bcb_query_end_date,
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

    def test_bcb_does_not_schedule_future_months(self):
        self.assertEqual(
            bcb_months_to_process(
                2026, 11, 2027, 2, {}, self.now, 2, 365,
            ),
            [(2026, 11), (2026, 12)],
        )
        with self.assertRaisesRegex(ValueError, "ainda não está disponível"):
            bcb_months_to_process(
                2026, 11, 2027, 2, {}, self.now, 2, 365,
                requested_period="2027-01",
            )

    def test_bcb_query_end_date_caps_current_month_to_today(self):
        self.assertEqual(
            bcb_query_end_date(2026, 12, self.now),
            self.now.date(),
        )
        self.assertEqual(
            bcb_query_end_date(2026, 11, self.now),
            datetime(2026, 11, 30).date(),
        )
        with self.assertRaisesRegex(ValueError, "ainda não está disponível"):
            bcb_query_end_date(2027, 1, self.now)

    def test_bcb_304_fallback_uses_previous_day_and_stays_in_month(self):
        self.assertEqual(
            bcb_fallback_end_date(2026, 12, datetime(2026, 12, 11).date()),
            datetime(2026, 12, 10).date(),
        )
        with self.assertRaisesRegex(ValueError, "não há um dia anterior"):
            bcb_fallback_end_date(
                2026, 12, datetime(2026, 12, 1).date()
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

    def test_ingestion_markdown_cells_keep_magic_prefixes(self):
        repository_root = Path(__file__).resolve().parents[1]
        source = (
            repository_root / "notebooks/01_bronze_ingestao.py"
        ).read_text(encoding="utf-8")
        for index, cell in enumerate(source.split("# COMMAND ----------")):
            lines = cell.splitlines()
            markdown_start = next(
                (
                    line_index
                    for line_index, line in enumerate(lines)
                    if line.startswith("# MAGIC %md")
                ),
                None,
            )
            if markdown_start is not None:
                markdown_lines = lines[markdown_start:]
                self.assertTrue(
                    all(not line.strip() or line.startswith("# MAGIC")
                        for line in markdown_lines),
                    f"Markdown cell {index} contains non-magic content",
                )

    def test_notebooks_use_single_landing_volume_structure(self):
        repository_root = Path(__file__).resolve().parents[1]
        setup_source = (
            repository_root / "notebooks/00_setup.py"
        ).read_text(encoding="utf-8")
        bronze_source = (
            repository_root / "notebooks/01_bronze_ingestao.py"
        ).read_text(encoding="utf-8")
        for source in (setup_source, bronze_source):
            self.assertIn("`agro-soja`.bronze.landing", source)
            for legacy_volume in ("landing_ibge", "landing_bcb", "landing_cepea"):
                self.assertNotIn(legacy_volume, source)
            for folder in (
                "/Volumes/agro-soja/bronze/landing/ibge",
                "/Volumes/agro-soja/bronze/landing/bcb",
                "/Volumes/agro-soja/bronze/landing/cepea",
            ):
                self.assertIn(folder, source)

    def test_bronze_auto_loader_uses_explicit_schemas_for_empty_landing(self):
        repository_root = Path(__file__).resolve().parents[1]
        bronze_source = (
            repository_root / "notebooks/01_bronze_ingestao.py"
        ).read_text(encoding="utf-8")
        self.assertIn("SCHEMA_POR_FONTE", bronze_source)
        self.assertIn(".schema(SCHEMA_POR_FONTE[FONTE])", bronze_source)
        self.assertIn(
            'option("cloudFiles.schemaEvolutionMode", "none")',
            bronze_source,
        )
        self.assertNotIn(
            'option("cloudFiles.schemaEvolutionMode", "addNewColumns")',
            bronze_source,
        )
        self.assertNotIn(
            'option("cloudFiles.inferColumnTypes", "true")',
            bronze_source,
        )
        schema_by_source = bronze_source.split(
            "SCHEMA_POR_FONTE = {", 1
        )[1].split("\n}\n_CHECKPOINT_SCHEMA", 1)[0]
        for source_name, partition_columns in {
            "ibge": ("ano",),
            "bcb": ("series_id", "ano", "mes"),
            "cepea": ("ano", "mes"),
        }.items():
            source_schema = schema_by_source.split(
                f'"{source_name}": T.StructType([', 1
            )[1].split("]),", 1)[0]
            for column in partition_columns:
                self.assertIn(
                    f'T.StructField("{column}", T.StringType(), True)',
                    source_schema,
                )


if __name__ == "__main__":
    unittest.main()
