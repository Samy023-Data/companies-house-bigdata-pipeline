import sqlite3
import tempfile
import unittest
from pathlib import Path

from src.local_runner import parse_iso_date, run_local_pipeline, split_sic
from src.streaming.kafka_producer import row_to_event

SAMPLE_CSV = Path(__file__).resolve().parent.parent / "data" / "sample" / "companies_house_sample.csv"


class TestCompaniesHousePipeline(unittest.TestCase):
    def test_parse_iso_date_uk_format(self) -> None:
        self.assertEqual(parse_iso_date("11/09/2012"), "2012-09-11")
        self.assertEqual(parse_iso_date("30/06/2024"), "2024-06-30")
        self.assertIsNone(parse_iso_date("United Kingdom"))
        self.assertIsNone(parse_iso_date(""))

    def test_split_sic_code_and_description(self) -> None:
        self.assertEqual(split_sic("99999 - Dormant Company"), ("99999", "Dormant Company"))
        self.assertEqual(split_sic("59112 - Video production activities"), ("59112", "Video production activities"))
        self.assertEqual(split_sic("None Supplied"), (None, "None Supplied"))

    def test_kafka_event_serialization(self) -> None:
        event = row_to_event({
            "CompanyNumber": "08209948",
            "CompanyName": "ACME LTD",
            "CompanyStatus": "Active",
            "CompanyCategory": "Private Limited Company",
            "CountryOfOrigin": "United Kingdom",
            "IncorporationDate": "11/09/2012",
            "SICCode.SicText_1": "99999 - Dormant Company",
            "RegAddress.PostTown": "LONDON",
        })
        self.assertEqual(event["company_number"], "08209948")
        self.assertEqual(event["company_status"], "Active")
        self.assertIn("event_timestamp", event)

    def test_end_to_end_medallion_and_quarantine(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "dw.sqlite"
            report_path = Path(tmpdir) / "dq.json"
            report = run_local_pipeline(SAMPLE_CSV, db_path, report_path, min_valid_rate=0.95)

            self.assertEqual(report["status"], "PASSED")
            metrics = report["metrics"]
            self.assertEqual(metrics["bronze_rows"], 1000)
            self.assertEqual(metrics["silver_rows"], 992)
            self.assertEqual(metrics["quarantine_rows"], 8)
            self.assertGreater(metrics["gold_tables"]["dim_sic_codes"], 992)
            self.assertGreater(metrics["gold_tables"]["dim_previous_names"], 100)

            conn = sqlite3.connect(db_path)
            try:
                cur = conn.cursor()
                # Vérification de l'unpivot sur une société ayant plus de 4 anciens noms
                max_changes = cur.execute(
                    "SELECT MAX(cnt) FROM (SELECT COUNT(*) AS cnt FROM dim_previous_names GROUP BY company_number)"
                ).fetchone()[0]
                self.assertGreaterEqual(max_changes, 4)

                # Vérification du parsing ISO des dates d'immatriculation (aucune date dd/MM/yyyy restante)
                bad_dates = cur.execute(
                    "SELECT COUNT(*) FROM fact_company_filings WHERE incorporation_date LIKE '%/%'"
                ).fetchone()[0]
                self.assertEqual(bad_dates, 0)
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
