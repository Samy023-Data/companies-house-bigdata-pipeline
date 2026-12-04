"""Repository SQLite/Gold du Data Warehouse en étoile et des tables de gouvernance.

Suit le pattern Repository : toute la persistance SQL (DDL, UPSERT idempotents,
tables de quarantaine, historique des micro-batches et requêtes analytiques KYC)
est isolée ici pour rester indépendante du moteur d'ingestion et de l'interface.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path


DDL_SCHEMA = """
CREATE TABLE IF NOT EXISTS dim_company (
    company_number TEXT PRIMARY KEY,
    company_name TEXT NOT NULL,
    company_category TEXT,
    company_status TEXT NOT NULL,
    country_of_origin TEXT,
    account_category TEXT,
    company_uri TEXT
);

CREATE TABLE IF NOT EXISTS dim_address (
    company_number TEXT PRIMARY KEY REFERENCES dim_company(company_number),
    care_of TEXT,
    po_box TEXT,
    address_line_1 TEXT,
    address_line_2 TEXT,
    post_town TEXT,
    county TEXT,
    country TEXT,
    post_code TEXT
);

CREATE TABLE IF NOT EXISTS dim_sic_codes (
    sic_id INTEGER PRIMARY KEY AUTOINCREMENT,
    company_number TEXT NOT NULL REFERENCES dim_company(company_number),
    sic_rank INTEGER NOT NULL,
    sic_code TEXT,
    sic_description TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_previous_names (
    previous_name_id INTEGER PRIMARY KEY AUTOINCREMENT,
    company_number TEXT NOT NULL REFERENCES dim_company(company_number),
    change_rank INTEGER NOT NULL,
    change_date TEXT,
    previous_company_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_company_filings (
    company_number TEXT PRIMARY KEY REFERENCES dim_company(company_number),
    incorporation_date TEXT,
    dissolution_date TEXT,
    accounts_ref_day INTEGER,
    accounts_ref_month INTEGER,
    accounts_next_due_date TEXT,
    accounts_last_made_up TEXT,
    returns_next_due_date TEXT,
    returns_last_made_up TEXT,
    conf_stmt_next_due_date TEXT,
    conf_stmt_last_made_up TEXT,
    num_mort_charges INTEGER,
    num_mort_outstanding INTEGER,
    num_mort_part_satisfied INTEGER,
    num_mort_satisfied INTEGER,
    num_gen_partners INTEGER,
    num_lim_partners INTEGER
);

CREATE TABLE IF NOT EXISTS quarantine_rejects (
    reject_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id INTEGER NOT NULL,
    source_row_index INTEGER NOT NULL,
    company_number TEXT,
    company_name TEXT,
    reason TEXT NOT NULL,
    raw_preview TEXT,
    rejected_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_runs (
    batch_id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at_utc TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    offset_start INTEGER NOT NULL,
    offset_end INTEGER NOT NULL,
    bronze_rows INTEGER NOT NULL,
    silver_rows INTEGER NOT NULL,
    quarantine_rows INTEGER NOT NULL,
    valid_rate REAL NOT NULL,
    duration_ms REAL NOT NULL,
    throughput_rows_per_sec REAL NOT NULL,
    dq_status TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dim_company_status ON dim_company(company_status);
CREATE INDEX IF NOT EXISTS idx_dim_address_town ON dim_address(post_town);
CREATE INDEX IF NOT EXISTS idx_dim_sic_company ON dim_sic_codes(company_number);
CREATE INDEX IF NOT EXISTS idx_dim_prev_company ON dim_previous_names(company_number);
"""


class WarehouseRepository:
    """Encapsule l'accès au Data Warehouse Gold (modèle en étoile + gouvernance)."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.ensure_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def ensure_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(DDL_SCHEMA)

    def reset(self) -> None:
        if self.db_path.exists():
            self.db_path.unlink()
        self.ensure_schema()

    def get_current_offset(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COALESCE(MAX(offset_end), 0) AS off FROM batch_runs").fetchone()
            return int(row["off"]) if row else 0

    def persist_batch(
        self,
        silver_records: dict[str, dict],
        quarantine_records: list[dict],
        batch_meta: dict,
    ) -> int:
        """Persiste un micro-batch de manière atomique et idempotente (UPSERT)."""
        with self._connect() as conn:
            cur = conn.cursor()
            cur.execute(
                """
                INSERT INTO batch_runs (
                    started_at_utc, source_mode, offset_start, offset_end,
                    bronze_rows, silver_rows, quarantine_rows, valid_rate,
                    duration_ms, throughput_rows_per_sec, dq_status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_meta["started_at_utc"],
                    batch_meta["source_mode"],
                    batch_meta["offset_start"],
                    batch_meta["offset_end"],
                    batch_meta["bronze_rows"],
                    batch_meta["silver_rows"],
                    batch_meta["quarantine_rows"],
                    batch_meta["valid_rate"],
                    batch_meta["duration_ms"],
                    batch_meta["throughput_rows_per_sec"],
                    batch_meta["dq_status"],
                ),
            )
            batch_id = int(cur.lastrowid)

            for rec in silver_records.values():
                cn = rec["company_number"]
                cur.execute(
                    "INSERT OR REPLACE INTO dim_company VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        cn,
                        rec["company_name"],
                        rec["company_category"],
                        rec["company_status"],
                        rec["country_of_origin"],
                        rec["account_category"],
                        rec["company_uri"],
                    ),
                )
                cur.execute(
                    "INSERT OR REPLACE INTO dim_address VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        cn,
                        rec["care_of"],
                        rec["po_box"],
                        rec["address_line_1"],
                        rec["address_line_2"],
                        rec["post_town"],
                        rec["county"],
                        rec["country"],
                        rec["post_code"],
                    ),
                )
                cur.execute("DELETE FROM dim_sic_codes WHERE company_number = ?", (cn,))
                for rank, code, desc in rec["sics"]:
                    cur.execute(
                        "INSERT INTO dim_sic_codes (company_number, sic_rank, sic_code, sic_description) VALUES (?, ?, ?, ?)",
                        (cn, rank, code, desc),
                    )
                cur.execute("DELETE FROM dim_previous_names WHERE company_number = ?", (cn,))
                for rank, pdate, pname in rec["previous_names"]:
                    cur.execute(
                        "INSERT INTO dim_previous_names (company_number, change_rank, change_date, previous_company_name) VALUES (?, ?, ?, ?)",
                        (cn, rank, pdate, pname),
                    )
                cur.execute(
                    "INSERT OR REPLACE INTO fact_company_filings VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        cn,
                        rec["incorporation_date"],
                        rec["dissolution_date"],
                        rec["accounts_ref_day"],
                        rec["accounts_ref_month"],
                        rec["accounts_next_due_date"],
                        rec["accounts_last_made_up"],
                        rec["returns_next_due_date"],
                        rec["returns_last_made_up"],
                        rec["conf_stmt_next_due_date"],
                        rec["conf_stmt_last_made_up"],
                        rec["num_mort_charges"],
                        rec["num_mort_outstanding"],
                        rec["num_mort_part_satisfied"],
                        rec["num_mort_satisfied"],
                        rec["num_gen_partners"],
                        rec["num_lim_partners"],
                    ),
                )

            for q in quarantine_records:
                cur.execute(
                    """
                    INSERT INTO quarantine_rejects (
                        batch_id, source_row_index, company_number, company_name,
                        reason, raw_preview, rejected_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        q["source_row_index"],
                        q.get("company_number", ""),
                        q.get("company_name", ""),
                        q["reason"],
                        json.dumps(q.get("raw_preview", {}), ensure_ascii=False),
                        batch_meta["started_at_utc"],
                    ),
                )
            conn.commit()
            return batch_id

    def get_warehouse_stats(self, total_source_rows: int = 0) -> dict:
        with self._connect() as conn:
            tables = [
                "dim_company",
                "dim_address",
                "dim_sic_codes",
                "dim_previous_names",
                "fact_company_filings",
            ]
            gold_counts = {
                t: int(conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
                for t in tables
            }
            agg = conn.execute(
                """
                SELECT
                    COUNT(*) AS batches_executed,
                    COALESCE(SUM(bronze_rows), 0) AS total_bronze,
                    COALESCE(SUM(silver_rows), 0) AS total_silver,
                    COALESCE(SUM(quarantine_rows), 0) AS total_quarantine,
                    COALESCE(MAX(offset_end), 0) AS current_offset,
                    COALESCE(AVG(throughput_rows_per_sec), 0) AS avg_throughput
                FROM batch_runs
                """
            ).fetchone()
            total_bronze = int(agg["total_bronze"])
            total_silver = int(agg["total_silver"])
            total_quar = int(agg["total_quarantine"])
            valid_rate = round(total_silver / total_bronze, 4) if total_bronze else 0.0
            return {
                "batches_executed": int(agg["batches_executed"]),
                "current_offset": int(agg["current_offset"]),
                "total_source_rows": total_source_rows,
                "remaining_source_rows": max(0, total_source_rows - int(agg["current_offset"])),
                "bronze_rows": total_bronze,
                "silver_rows": total_silver,
                "quarantine_rows": total_quar,
                "valid_rate": valid_rate,
                "avg_throughput_rows_per_sec": round(float(agg["avg_throughput"]), 1),
                "gold_tables": gold_counts,
            }

    def get_batch_history(self) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM batch_runs ORDER BY batch_id ASC").fetchall()
            return [dict(r) for r in rows]

    def get_quarantine_rows(self, limit: int = 100) -> list[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM quarantine_rejects ORDER BY reject_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
            return [dict(r) for r in rows]

    def search_companies(
        self,
        query: str = "",
        status: str = "",
        post_town: str = "",
        limit: int = 50,
    ) -> list[dict]:
        clauses = ["1=1"]
        params: list = []
        if query.strip():
            like = f"%{query.strip()}%"
            clauses.append("(c.company_name LIKE ? OR c.company_number LIKE ?)")
            params.extend([like, like])
        if status.strip():
            clauses.append("c.company_status = ?")
            params.append(status.strip())
        if post_town.strip():
            clauses.append("a.post_town LIKE ?")
            params.append(f"%{post_town.strip().upper()}%")
        params.append(limit)
        sql = f"""
            SELECT
                c.company_number, c.company_name, c.company_category,
                c.company_status, c.account_category, c.country_of_origin,
                a.post_town, a.post_code,
                f.incorporation_date, f.num_mort_charges, f.num_mort_outstanding
            FROM dim_company c
            LEFT JOIN dim_address a ON a.company_number = c.company_number
            LEFT JOIN fact_company_filings f ON f.company_number = c.company_number
            WHERE {' AND '.join(clauses)}
            ORDER BY c.company_name ASC
            LIMIT ?
        """
        with self._connect() as conn:
            return [dict(r) for r in conn.execute(sql, params).fetchall()]

    def get_company_profile(self, company_number: str) -> dict | None:
        cn = company_number.strip().upper()
        with self._connect() as conn:
            comp = conn.execute("SELECT * FROM dim_company WHERE company_number = ?", (cn,)).fetchone()
            if not comp:
                return None
            addr = conn.execute("SELECT * FROM dim_address WHERE company_number = ?", (cn,)).fetchone()
            filings = conn.execute("SELECT * FROM fact_company_filings WHERE company_number = ?", (cn,)).fetchone()
            sics = conn.execute(
                "SELECT sic_rank, sic_code, sic_description FROM dim_sic_codes WHERE company_number = ? ORDER BY sic_rank",
                (cn,),
            ).fetchall()
            prevs = conn.execute(
                "SELECT change_rank, change_date, previous_company_name FROM dim_previous_names WHERE company_number = ? ORDER BY change_rank",
                (cn,),
            ).fetchall()
            return {
                "company": dict(comp),
                "address": dict(addr) if addr else {},
                "filings": dict(filings) if filings else {},
                "sic_codes": [dict(r) for r in sics],
                "previous_names": [dict(r) for r in prevs],
            }

    def get_analytics_dashboard(self) -> dict:
        with self._connect() as conn:
            status_dist = [
                dict(r)
                for r in conn.execute(
                    "SELECT company_status AS label, COUNT(*) AS count FROM dim_company GROUP BY company_status ORDER BY count DESC"
                ).fetchall()
            ]
            category_dist = [
                dict(r)
                for r in conn.execute(
                    "SELECT company_category AS label, COUNT(*) AS count FROM dim_company GROUP BY company_category ORDER BY count DESC LIMIT 8"
                ).fetchall()
            ]
            top_towns = [
                dict(r)
                for r in conn.execute(
                    """
                    SELECT a.post_town AS label, COUNT(*) AS count
                    FROM dim_address a
                    JOIN dim_company c ON c.company_number = a.company_number
                    WHERE a.post_town <> ''
                    GROUP BY a.post_town
                    ORDER BY count DESC
                    LIMIT 10
                    """
                ).fetchall()
            ]
            top_sics = [
                dict(r)
                for r in conn.execute(
                    """
                    SELECT COALESCE(sic_code, 'N/A') AS sic_code, sic_description, COUNT(*) AS count
                    FROM dim_sic_codes
                    WHERE sic_rank = 1
                    GROUP BY sic_code, sic_description
                    ORDER BY count DESC
                    LIMIT 10
                    """
                ).fetchall()
            ]
            inc_years = [
                dict(r)
                for r in conn.execute(
                    """
                    SELECT SUBSTR(incorporation_date, 1, 4) AS year, COUNT(*) AS count
                    FROM fact_company_filings
                    WHERE incorporation_date IS NOT NULL AND LENGTH(incorporation_date) >= 4
                    GROUP BY year
                    ORDER BY year ASC
                    """
                ).fetchall()
            ]
            top_renamed = [
                dict(r)
                for r in conn.execute(
                    """
                    SELECT c.company_number, c.company_name, c.company_status, COUNT(*) AS rename_count
                    FROM dim_company c
                    JOIN dim_previous_names p ON p.company_number = c.company_number
                    GROUP BY c.company_number, c.company_name, c.company_status
                    ORDER BY rename_count DESC
                    LIMIT 10
                    """
                ).fetchall()
            ]
            mortgage_summary = dict(
                conn.execute(
                    """
                    SELECT
                        COALESCE(SUM(num_mort_charges), 0) AS total_charges,
                        COALESCE(SUM(num_mort_outstanding), 0) AS total_outstanding,
                        COALESCE(SUM(num_mort_satisfied), 0) AS total_satisfied,
                        SUM(CASE WHEN num_mort_outstanding > 0 THEN 1 ELSE 0 END) AS companies_with_outstanding
                    FROM fact_company_filings
                    """
                ).fetchone()
            )
            return {
                "status_distribution": status_dist,
                "category_distribution": category_dist,
                "top_towns": top_towns,
                "top_sic_sectors": top_sics,
                "incorporations_by_year": inc_years,
                "top_renamed_companies": top_renamed,
                "mortgage_summary": mortgage_summary,
            }
