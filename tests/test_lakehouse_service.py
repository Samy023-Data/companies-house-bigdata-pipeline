import tempfile
import unittest
from pathlib import Path

from src.catalog.metadata_catalog import get_catalog_payload, scan_source_schema
from src.services.pipeline_service import LakehousePipelineService

SAMPLE_CSV = Path(__file__).resolve().parent.parent / "data" / "sample" / "companies_house_sample.csv"


class TestLakehouseServiceAndCatalog(unittest.TestCase):
    def test_catalog_schema_precheck_and_lineage(self) -> None:
        pre = scan_source_schema(SAMPLE_CSV)
        self.assertTrue(pre["exists"])
        self.assertEqual(pre["status"], "VALID_CONTRACT")
        self.assertEqual(pre["row_count"], 1000)
        self.assertGreaterEqual(pre["column_count"], 50)
        self.assertEqual(pre["missing_required_columns"], [])

        payload = get_catalog_payload(SAMPLE_CSV)
        self.assertGreaterEqual(payload["field_count"], 10)
        self.assertEqual(len(payload["lineage"]), 5)

    def test_incremental_microbatches_and_idempotent_reset(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "lakehouse.sqlite"
            svc = LakehousePipelineService(source_csv=SAMPLE_CSV, db_path=db_path)

            # Batch 1 : 300 premières lignes
            b1 = svc.run_next_microbatch(batch_size=300)
            self.assertEqual(b1["status"], "INGESTED")
            self.assertEqual(b1["batch_id"], 1)
            self.assertEqual(b1["batch"]["bronze_rows"], 300)
            self.assertGreater(b1["batch"]["throughput_rows_per_sec"], 0)
            self.assertEqual(svc.get_stats()["current_offset"], 300)

            # Compléter le reste en micro-batches
            done = svc.run_all_remaining(batch_size=350)
            self.assertEqual(done["status"], "COMPLETED")
            stats = svc.get_stats()
            self.assertEqual(stats["bronze_rows"], 1000)
            self.assertEqual(stats["silver_rows"], 992)
            self.assertEqual(stats["quarantine_rows"], 8)
            self.assertEqual(stats["remaining_source_rows"], 0)
            self.assertEqual(stats["gold_tables"]["dim_company"], 992)
            self.assertEqual(stats["gold_tables"]["dim_sic_codes"], 1275)
            self.assertEqual(stats["gold_tables"]["dim_previous_names"], 250)

            # Recherche KYC et fiche détaillée
            london = svc.repo.search_companies(post_town="LONDON", status="Active", limit=10)
            self.assertGreater(len(london), 0)
            profile = svc.repo.get_company_profile(london[0]["company_number"])
            self.assertIsNotNone(profile)
            self.assertEqual(profile["company"]["company_status"], "Active")

            # Audit de la quarantaine
            q_rows = svc.repo.get_quarantine_rows()
            self.assertEqual(len(q_rows), 8)

            # Reset propre
            reset_stats = svc.reset_warehouse()
            self.assertEqual(reset_stats["bronze_rows"], 0)
            self.assertEqual(reset_stats["gold_tables"]["dim_company"], 0)

    def test_fastapi_endpoints_if_installed(self) -> None:
        try:
            from fastapi.testclient import TestClient
            from api.main import create_app
        except ImportError:
            self.skipTest("FastAPI non installé dans l'environnement CI minimal")

        with tempfile.TemporaryDirectory() as tmpdir:
            app = create_app(source_csv=SAMPLE_CSV, db_path=Path(tmpdir) / "api_dw.sqlite")
            client = TestClient(app)

            self.assertEqual(client.get("/health").status_code, 200)
            r_cat = client.get("/api/v1/catalog")
            self.assertEqual(r_cat.status_code, 200)
            self.assertEqual(r_cat.json()["source_precheck"]["status"], "VALID_CONTRACT")

            r_run = client.post("/api/v1/batches/run?batch_size=250")
            self.assertEqual(r_run.status_code, 200)
            self.assertEqual(r_run.json()["status"], "INGESTED")
            self.assertEqual(r_run.json()["warehouse"]["current_offset"], 250)

            r_all = client.post("/api/v1/batches/run-all?batch_size=400")
            self.assertEqual(r_all.status_code, 200)
            self.assertEqual(r_all.json()["warehouse"]["silver_rows"], 992)

            r_quar = client.get("/api/v1/quarantine")
            self.assertEqual(r_quar.json()["count"], 8)

            r_ana = client.get("/api/v1/analytics")
            self.assertEqual(r_ana.status_code, 200)
            self.assertGreater(len(r_ana.json()["status_distribution"]), 0)


if __name__ == "__main__":
    unittest.main()
