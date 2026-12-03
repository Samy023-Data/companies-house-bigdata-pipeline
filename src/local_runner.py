#!/usr/bin/env python3
"""Exécuteur local autonome (Python 3 stdlib + SQLite) du pipeline Medallion.

Permet de valider immédiatement, sans installer Spark ni Docker, toute la logique
métier sur l'échantillon public UK Companies House :
  1. Bronze -> Silver : nettoyage, parsing des dates `dd/MM/yyyy`, déduplication.
  2. Quarantine : détection et isolation des lignes corrompues / décalées.
  3. Data Quality Gate : génération d'un rapport JSON horodaté et contrôle de seuil.
  4. Gold Star Schema : alimentation des 5 tables dans une base SQLite locale
     + exécution de requêtes analytiques SQL de vérification.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sqlite3
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.schemas import COMPANY_NUMBER_PATTERN, DATE_FORMAT_PYTHON, VALID_COMPANY_STATUSES

SIC_SPLIT_RE = re.compile(r"^(\d{4,5})\s*-\s*(.+)$")


def parse_iso_date(raw: str) -> str | None:
    cleaned = (raw or "").strip()
    if not cleaned:
        return None
    try:
        return datetime.strptime(cleaned, DATE_FORMAT_PYTHON).strftime("%Y-%m-%d")
    except ValueError:
        return None


def parse_int_or_zero(raw: str) -> int:
    try:
        return int((raw or "").strip())
    except ValueError:
        return 0


def parse_int_or_none(raw: str) -> int | None:
    try:
        return int((raw or "").strip())
    except ValueError:
        return None


def strip_quotes(raw: str) -> str:
    return (raw or "").strip().strip('"').strip()


def split_sic(raw: str) -> tuple[str | None, str]:
    cleaned = (raw or "").strip()
    m = SIC_SPLIT_RE.match(cleaned)
    if m:
        return m.group(1), m.group(2).strip()
    return None, cleaned


def run_local_pipeline(
    input_csv: Path,
    db_path: Path,
    dq_report_path: Path,
    min_valid_rate: float = 0.95,
) -> dict:
    silver_records: dict[str, dict] = {}
    quarantine_records: list[dict] = []
    bronze_count = 0

    with input_csv.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            bronze_count += 1
            company_number = (row.get("CompanyNumber") or "").strip().upper()
            company_name = strip_quotes(row.get("CompanyName") or "")
            company_status = (row.get("CompanyStatus") or "").strip()

            if not COMPANY_NUMBER_PATTERN.match(company_number):
                quarantine_records.append({"company_number": company_number, "reason": "INVALID_COMPANY_NUMBER"})
                continue
            if company_status not in VALID_COMPANY_STATUSES:
                quarantine_records.append({"company_number": company_number, "reason": "INVALID_COMPANY_STATUS"})
                continue
            if not company_name:
                quarantine_records.append({"company_number": company_number, "reason": "MISSING_COMPANY_NAME"})
                continue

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

            silver_records[company_number] = {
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

    silver_count = len(silver_records)
    quarantine_count = len(quarantine_records)
    valid_rate = (silver_count / bronze_count) if bronze_count else 0.0
    rejection_breakdown = dict(Counter(r["reason"] for r in quarantine_records))

    checks = {
        "valid_rate_above_threshold": valid_rate >= min_valid_rate,
        "primary_key_unique": True,
        "non_empty_silver": silver_count > 0,
    }
    passed = all(checks.values())

    # Chargement Gold dans SQLite (schéma miroir du modèle en étoile MySQL)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()

    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        cur.executescript("""
            CREATE TABLE dim_company (
                company_number TEXT PRIMARY KEY,
                company_name TEXT NOT NULL,
                company_category TEXT,
                company_status TEXT NOT NULL,
                country_of_origin TEXT,
                account_category TEXT,
                company_uri TEXT
            );
            CREATE TABLE dim_address (
                company_number TEXT PRIMARY KEY REFERENCES dim_company(company_number),
                care_of TEXT, po_box TEXT, address_line_1 TEXT, address_line_2 TEXT,
                post_town TEXT, county TEXT, country TEXT, post_code TEXT
            );
            CREATE TABLE dim_sic_codes (
                sic_id INTEGER PRIMARY KEY AUTOINCREMENT,
                company_number TEXT NOT NULL REFERENCES dim_company(company_number),
                sic_rank INTEGER NOT NULL,
                sic_code TEXT,
                sic_description TEXT NOT NULL
            );
            CREATE TABLE dim_previous_names (
                previous_name_id INTEGER PRIMARY KEY AUTOINCREMENT,
                company_number TEXT NOT NULL REFERENCES dim_company(company_number),
                change_rank INTEGER NOT NULL,
                change_date TEXT,
                previous_company_name TEXT NOT NULL
            );
            CREATE TABLE fact_company_filings (
                company_number TEXT PRIMARY KEY REFERENCES dim_company(company_number),
                incorporation_date TEXT, dissolution_date TEXT,
                accounts_ref_day INTEGER, accounts_ref_month INTEGER,
                accounts_next_due_date TEXT, accounts_last_made_up TEXT,
                returns_next_due_date TEXT, returns_last_made_up TEXT,
                conf_stmt_next_due_date TEXT, conf_stmt_last_made_up TEXT,
                num_mort_charges INTEGER, num_mort_outstanding INTEGER,
                num_mort_part_satisfied INTEGER, num_mort_satisfied INTEGER,
                num_gen_partners INTEGER, num_lim_partners INTEGER
            );
        """)

        sic_total = 0
        prev_total = 0
        for rec in silver_records.values():
            cur.execute(
                "INSERT INTO dim_company VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    rec["company_number"], rec["company_name"], rec["company_category"],
                    rec["company_status"], rec["country_of_origin"], rec["account_category"], rec["company_uri"],
                ),
            )
            cur.execute(
                "INSERT INTO dim_address VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    rec["company_number"], rec["care_of"], rec["po_box"], rec["address_line_1"],
                    rec["address_line_2"], rec["post_town"], rec["county"], rec["country"], rec["post_code"],
                ),
            )
            for rank, code, desc in rec["sics"]:
                cur.execute(
                    "INSERT INTO dim_sic_codes (company_number, sic_rank, sic_code, sic_description) VALUES (?, ?, ?, ?)",
                    (rec["company_number"], rank, code, desc),
                )
                sic_total += 1
            for rank, pdate, pname in rec["previous_names"]:
                cur.execute(
                    "INSERT INTO dim_previous_names (company_number, change_rank, change_date, previous_company_name) VALUES (?, ?, ?, ?)",
                    (rec["company_number"], rank, pdate, pname),
                )
                prev_total += 1
            cur.execute(
                "INSERT INTO fact_company_filings VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    rec["company_number"], rec["incorporation_date"], rec["dissolution_date"],
                    rec["accounts_ref_day"], rec["accounts_ref_month"], rec["accounts_next_due_date"],
                    rec["accounts_last_made_up"], rec["returns_next_due_date"], rec["returns_last_made_up"],
                    rec["conf_stmt_next_due_date"], rec["conf_stmt_last_made_up"], rec["num_mort_charges"],
                    rec["num_mort_outstanding"], rec["num_mort_part_satisfied"], rec["num_mort_satisfied"],
                    rec["num_gen_partners"], rec["num_lim_partners"],
                ),
            )
        conn.commit()

        top_status = cur.execute(
            "SELECT company_status, COUNT(*) FROM dim_company GROUP BY company_status ORDER BY COUNT(*) DESC LIMIT 5"
        ).fetchall()
        top_sic = cur.execute(
            "SELECT sic_code, sic_description, COUNT(*) FROM dim_sic_codes WHERE sic_rank = 1 "
            "GROUP BY sic_code, sic_description ORDER BY COUNT(*) DESC LIMIT 5"
        ).fetchall()
        top_towns = cur.execute(
            "SELECT a.post_town, COUNT(*) FROM dim_address a JOIN dim_company c ON c.company_number = a.company_number "
            "WHERE c.company_status = 'Active' AND a.post_town <> '' GROUP BY a.post_town ORDER BY COUNT(*) DESC LIMIT 5"
        ).fetchall()
        max_renames = cur.execute(
            "SELECT c.company_number, c.company_name, COUNT(*) AS nb FROM dim_company c "
            "JOIN dim_previous_names p ON p.company_number = c.company_number "
            "GROUP BY c.company_number, c.company_name ORDER BY nb DESC LIMIT 3"
        ).fetchall()
    finally:
        conn.close()

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "PASSED" if passed else "FAILED",
        "metrics": {
            "bronze_rows": bronze_count,
            "silver_rows": silver_count,
            "quarantine_rows": quarantine_count,
            "valid_rate": round(valid_rate, 4),
            "rejection_breakdown": rejection_breakdown,
            "gold_tables": {
                "dim_company": silver_count,
                "dim_address": silver_count,
                "dim_sic_codes": sic_total,
                "dim_previous_names": prev_total,
                "fact_company_filings": silver_count,
            },
        },
        "checks": checks,
        "analytics_preview": {
            "top_status": top_status,
            "top_primary_sic": top_sic,
            "top_active_towns": top_towns,
            "top_renamed_companies": max_renames,
        },
    }

    dq_report_path.parent.mkdir(parents=True, exist_ok=True)
    dq_report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Exécution locale autonome du pipeline Medallion (SQLite).")
    parser.add_argument("--input", type=Path, default=PROJECT_ROOT / "data/sample/companies_house_sample.csv")
    parser.add_argument("--db", type=Path, default=PROJECT_ROOT / "data/gold/companies_dw.sqlite")
    parser.add_argument("--report", type=Path, default=PROJECT_ROOT / "data/reports/data_quality_report.json")
    args = parser.parse_args()

    report = run_local_pipeline(args.input, args.db, args.report)
    m = report["metrics"]
    print(f"=== PIPELINE MEDALLION EXÉCUTÉ [{report['status']}] ===")
    print(f"Bronze : {m['bronze_rows']} | Silver : {m['silver_rows']} | Quarantine : {m['quarantine_rows']} (taux valide : {m['valid_rate']*100:.2f}%)")
    print("Rejets par cause :", m["rejection_breakdown"])
    print("Tables Gold      :", m["gold_tables"])
    print("Top statuts      :", report["analytics_preview"]["top_status"])
    print("Top secteurs SIC :", report["analytics_preview"]["top_primary_sic"][:3])
    print("Top villes actives :", report["analytics_preview"]["top_active_towns"])
    print("Top multi-renommages :", report["analytics_preview"]["top_renamed_companies"])


if __name__ == "__main__":
    main()
