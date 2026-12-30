import json
import sqlite3
import subprocess
import sys
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class TestCoreBankingETL(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        res = subprocess.run([sys.executable, str(ROOT / "src" / "etl_pipeline.py")], capture_output=True, text=True)
        if res.returncode != 0:
            raise RuntimeError(res.stderr)

    def test_zero_silent_data_loss_and_star_schema(self) -> None:
        summary = json.loads((ROOT / "data" / "processed" / "pipeline_metrics_summary.json").read_text(encoding="utf-8"))
        audit = summary["etl_audit"]
        self.assertEqual(audit["raw_rows_ingested"], audit["clean_rows_loaded"] + audit["quarantined_rows"])
        self.assertGreaterEqual(audit["dq_pass_rate_pct"], 95.0)
        ET.fromstring((ROOT / "assets" / "branch_npl_ranking.svg").read_text(encoding="utf-8"))

        conn = sqlite3.connect(ROOT / "data" / "processed" / "banking_star_dwh.sqlite")
        orphans = conn.execute(
            "SELECT COUNT(*) FROM fact_banking_accounts f LEFT JOIN dim_branch b ON f.branch_code = b.branch_code WHERE b.branch_code IS NULL;"
        ).fetchone()[0]
        conn.close()
        self.assertEqual(orphans, 0)

    def test_sbv_loan_group_boundaries(self) -> None:
        sys.path.insert(0, str(ROOT / "src"))
        from etl_pipeline import classify_sbv_loan_group

        expected = {0: 1, 9: 1, 10: 2, 90: 2, 91: 3, 180: 3, 181: 4, 360: 4, 361: 5}
        for dpd, group in expected.items():
            self.assertTrue(classify_sbv_loan_group(dpd, "Credit").startswith(f"Group {group} "), dpd)


if __name__ == "__main__":
    unittest.main()
