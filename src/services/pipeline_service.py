"""Service métier du pipeline Lakehouse Medallion (micro-batches incrémentaux & gouvernance).

Suit le pattern Service : isole les règles métier (validation Silver, isolation quarantaine,
unpivot SIC/PreviousNames, Data Quality Gate et calcul de débit) de la persistance SQL
(`WarehouseRepository`) et des interfaces (FastAPI, Streamlit, Airflow).
"""

from __future__ import annotations

import csv
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from src.catalog.metadata_catalog import get_catalog_payload, scan_source_schema
from src.local_runner import parse_int_or_none, parse_int_or_zero, parse_iso_date, split_sic, strip_quotes
from src.repositories.warehouse_repo import WarehouseRepository
from src.schemas import COMPANY_NUMBER_PATTERN, VALID_COMPANY_STATUSES


def transform_raw_row(row: dict, source_row_index: int) -> tuple[dict | None, dict | None]:
    """Valide et transforme une ligne Bronze en enregistrement Silver ou rejet Quarantaine."""
    company_number = (row.get("CompanyNumber") or "").strip().upper()
    company_name = strip_quotes(row.get("CompanyName") or "")
    company_status = (row.get("CompanyStatus") or "").strip()

    raw_preview = {
        "CompanyNumber": company_number,
        "CompanyName": company_name[:80],
        "CompanyStatus": company_status[:60],
        "CompanyCategory": (row.get("CompanyCategory") or "").strip()[:60],
    }

    if not COMPANY_NUMBER_PATTERN.match(company_number):
        return None, {
            "source_row_index": source_row_index,
            "company_number": company_number,
            "company_name": company_name,
            "reason": "INVALID_COMPANY_NUMBER",
            "raw_preview": raw_preview,
        }
    if company_status not in VALID_COMPANY_STATUSES:
        return None, {
            "source_row_index": source_row_index,
            "company_number": company_number,
            "company_name": company_name,
            "reason": "INVALID_COMPANY_STATUS",
            "raw_preview": raw_preview,
        }
    if not company_name:
        return None, {
            "source_row_index": source_row_index,
            "company_number": company_number,
            "company_name": company_name,
            "reason": "MISSING_COMPANY_NAME",
            "raw_preview": raw_preview,
        }

    sic_entries = []
    for rank in range(1, 5):
        raw_sic = (row.get(f"SICCode.SicText_{rank}") or "").strip()
        if raw_sic:
            code, desc = split_sic(raw_sic)
            sic_entries.append((rank, code, desc))

    prev_entries = []
    for rank in range(1, 11):
        pname = strip_quotes(row.get(f"PreviousName_{rank}.CompanyName") or "")
        pdate = parse_iso_date(row.get(f"PreviousName_{rank}.CONDATE") or "")
        if pname:
            prev_entries.append((rank, pdate, pname))

    silver_rec = {
        "company_number": company_number,
        "company_name": company_name,
        "company_category": (row.get("CompanyCategory") or "").strip(),
        "company_status": company_status,
        "country_of_origin": (row.get("CountryOfOrigin") or "").strip(),
        "account_category": (row.get("Accounts.AccountCategory") or "").strip(),
        "company_uri": (row.get("URI") or "").strip(),
        "care_of": (row.get("RegAddress.CareOf") or "").strip(),
        "po_box": (row.get("RegAddress.POBox") or "").strip(),
        "address_line_1": (row.get("RegAddress.AddressLine1") or "").strip(),
        "address_line_2": (row.get("RegAddress.AddressLine2") or "").strip(),
        "post_town": (row.get("RegAddress.PostTown") or "").strip().upper(),
        "county": (row.get("RegAddress.County") or "").strip().upper(),
        "country": (row.get("RegAddress.Country") or "").strip().upper(),
        "post_code": (row.get("RegAddress.PostCode") or "").strip().upper(),
        "incorporation_date": parse_iso_date(row.get("IncorporationDate") or ""),
        "dissolution_date": parse_iso_date(row.get("DissolutionDate") or ""),
        "accounts_ref_day": parse_int_or_none(row.get("Accounts.AccountRefDay") or ""),
        "accounts_ref_month": parse_int_or_none(row.get("Accounts.AccountRefMonth") or ""),
        "accounts_next_due_date": parse_iso_date(row.get("Accounts.NextDueDate") or ""),
        "accounts_last_made_up": parse_iso_date(row.get("Accounts.LastMadeUpDate") or ""),
        "returns_next_due_date": parse_iso_date(row.get("Returns.NextDueDate") or ""),
        "returns_last_made_up": parse_iso_date(row.get("Returns.LastMadeUpDate") or ""),
        "conf_stmt_next_due_date": parse_iso_date(row.get("ConfStmtNextDueDate") or ""),
        "conf_stmt_last_made_up": parse_iso_date(row.get("ConfStmtLastMadeUpDate") or ""),
        "num_mort_charges": parse_int_or_zero(row.get("Mortgages.NumMortCharges") or ""),
        "num_mort_outstanding": parse_int_or_zero(row.get("Mortgages.NumMortOutstanding") or ""),
        "num_mort_part_satisfied": parse_int_or_zero(row.get("Mortgages.NumMortPartSatisfied") or ""),
        "num_mort_satisfied": parse_int_or_zero(row.get("Mortgages.NumMortSatisfied") or ""),
        "num_gen_partners": parse_int_or_zero(row.get("LimitedPartnerships.NumGenPartners") or ""),
        "num_lim_partners": parse_int_or_zero(row.get("LimitedPartnerships.NumLimPartners") or ""),
        "sics": sic_entries,
        "previous_names": prev_entries,
    }
    return silver_rec, None


class LakehousePipelineService:
    """Service principal d'ingestion incrémentale (simulation flux Kafka -> Silver -> Gold)."""

    def __init__(self, source_csv: Path, db_path: Path, min_valid_rate: float = 0.95) -> None:
        self.source_csv = Path(source_csv)
        self.repo = WarehouseRepository(db_path)
        self.min_valid_rate = min_valid_rate
        self._cached_total_rows: int | None = None

    def get_total_source_rows(self) -> int:
        if self._cached_total_rows is None:
            info = scan_source_schema(self.source_csv)
            self._cached_total_rows = int(info.get("row_count", 0))
        return self._cached_total_rows

    def get_stats(self) -> dict:
        return self.repo.get_warehouse_stats(total_source_rows=self.get_total_source_rows())

    def get_catalog(self) -> dict:
        return get_catalog_payload(self.source_csv)

    def reset_warehouse(self) -> dict:
        self.repo.reset()
        return self.get_stats()

    def run_next_microbatch(
        self,
        batch_size: int = 200,
        source_mode: str = "kafka_microbatch_sim",
    ) -> dict:
        """Exécute le prochain micro-batch Bronze -> Silver/Quarantaine -> Gold."""
        offset_start = self.repo.get_current_offset()
        total_rows = self.get_total_source_rows()
        if offset_start >= total_rows:
            return {
                "status": "NO_MORE_ROWS",
                "message": "L'intégralité du registre source a déjà été ingérée.",
                "warehouse": self.get_stats(),
            }

        t0 = time.perf_counter()
        started_at = datetime.now(timezone.utc).isoformat()

        silver_records: dict[str, dict] = {}
        quarantine_records: list[dict] = []
        bronze_rows = 0

        with self.source_csv.open("r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for idx, row in enumerate(reader):
                if idx < offset_start:
                    continue
                if bronze_rows >= batch_size:
                    break
                bronze_rows += 1
                silver_rec, rej = transform_raw_row(row, source_row_index=idx + 1)
                if rej is not None:
                    quarantine_records.append(rej)
                elif silver_rec is not None:
                    silver_records[silver_rec["company_number"]] = silver_rec

        duration_ms = max((time.perf_counter() - t0) * 1000.0, 0.01)
        silver_count = len(silver_records)
        quarantine_count = len(quarantine_records)
        valid_rate = (silver_count / bronze_rows) if bronze_rows else 0.0
        dq_status = "PASSED" if (valid_rate >= self.min_valid_rate and silver_count > 0) else "WARNING"
        throughput = bronze_rows / (duration_ms / 1000.0)

        batch_meta = {
            "started_at_utc": started_at,
            "source_mode": source_mode,
            "offset_start": offset_start,
            "offset_end": offset_start + bronze_rows,
            "bronze_rows": bronze_rows,
            "silver_rows": silver_count,
            "quarantine_rows": quarantine_count,
            "valid_rate": round(valid_rate, 4),
            "duration_ms": round(duration_ms, 2),
            "throughput_rows_per_sec": round(throughput, 1),
            "dq_status": dq_status,
        }

        batch_id = self.repo.persist_batch(silver_records, quarantine_records, batch_meta)
        return {
            "status": "INGESTED",
            "batch_id": batch_id,
            "batch": batch_meta,
            "rejection_breakdown": dict(Counter(r["reason"] for r in quarantine_records)),
            "warehouse": self.get_stats(),
        }

    def run_all_remaining(self, batch_size: int = 250) -> dict:
        """Ingère tous les micro-batches restants jusqu'à complétion du registre."""
        batches = []
        while self.repo.get_current_offset() < self.get_total_source_rows():
            res = self.run_next_microbatch(batch_size=batch_size, source_mode="airflow_scheduled_microbatch")
            if res["status"] != "INGESTED":
                break
            batches.append(res["batch"])
        return {
            "status": "COMPLETED",
            "batches_run": len(batches),
            "batches": batches,
            "warehouse": self.get_stats(),
        }
