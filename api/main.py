"""API REST FastAPI — Pilotage du pipeline Lakehouse, Data Catalogue et Reporting KYC.

Lancement local :
    uvicorn api.main:app --reload --port 8000
Documentation interactive Swagger :
    http://localhost:8000/docs
"""

from __future__ import annotations

import os
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query

from src.services.pipeline_service import LakehousePipelineService

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CSV = Path(os.getenv("COMPANIES_SOURCE_CSV", str(PROJECT_ROOT / "data/sample/companies_house_sample.csv")))
DEFAULT_DB = Path(os.getenv("COMPANIES_DW_DB", str(PROJECT_ROOT / "data/gold/lakehouse_cockpit.sqlite")))


def create_app(source_csv: Path | None = None, db_path: Path | None = None) -> FastAPI:
    service = LakehousePipelineService(
        source_csv=source_csv or DEFAULT_CSV,
        db_path=db_path or DEFAULT_DB,
    )

    app = FastAPI(
        title="Companies House Lakehouse & Data Catalogue API",
        description=(
            "API de pilotage 1-clic du pipeline Big Data Medallion (Bronze -> Silver/Quarantaine -> Gold), "
            "Data Catalogue & gouvernance, et consultation KYC du registre d'entreprises."
        ),
        version="2.0.0",
    )

    @app.get("/health", tags=["System"])
    def health() -> dict:
        return {"status": "ok", "source_csv": service.source_csv.name}

    @app.get("/api/v1/warehouse/stats", tags=["Lakehouse"])
    def warehouse_stats() -> dict:
        return {
            "warehouse": service.get_stats(),
            "batch_history": service.repo.get_batch_history(),
        }

    @app.post("/api/v1/batches/run", tags=["Lakehouse"])
    def run_microbatch(
        batch_size: int = Query(default=200, ge=10, le=5000, description="Nombre de lignes à ingérer dans ce micro-batch"),
        source_mode: str = Query(default="kafka_microbatch_sim"),
    ) -> dict:
        return service.run_next_microbatch(batch_size=batch_size, source_mode=source_mode)

    @app.post("/api/v1/batches/run-all", tags=["Lakehouse"])
    def run_all_batches(
        batch_size: int = Query(default=250, ge=50, le=5000),
    ) -> dict:
        return service.run_all_remaining(batch_size=batch_size)

    @app.post("/api/v1/warehouse/reset", tags=["Lakehouse"])
    def reset_warehouse() -> dict:
        return {"status": "RESET", "warehouse": service.reset_warehouse()}

    @app.get("/api/v1/catalog", tags=["Governance & Data Catalogue"])
    def get_catalog() -> dict:
        return service.get_catalog()

    @app.get("/api/v1/quarantine", tags=["Governance & Data Catalogue"])
    def get_quarantine(limit: int = Query(default=100, ge=1, le=500)) -> dict:
        rows = service.repo.get_quarantine_rows(limit=limit)
        return {"count": len(rows), "items": rows}

    @app.get("/api/v1/analytics", tags=["KYC Reporting"])
    def get_analytics() -> dict:
        return service.repo.get_analytics_dashboard()

    @app.get("/api/v1/companies", tags=["KYC Reporting"])
    def search_companies(
        q: str = Query(default="", description="Recherche par nom ou numéro d'entreprise"),
        status: str = Query(default="", description="Filtre par statut légal (ex: Active, Liquidation)"),
        post_town: str = Query(default="", description="Filtre par ville (ex: LONDON)"),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> dict:
        items = service.repo.search_companies(query=q, status=status, post_town=post_town, limit=limit)
        return {"count": len(items), "items": items}

    @app.get("/api/v1/companies/{company_number}", tags=["KYC Reporting"])
    def get_company(company_number: str) -> dict:
        profile = service.repo.get_company_profile(company_number)
        if not profile:
            raise HTTPException(status_code=404, detail=f"Entreprise {company_number} introuvable dans la couche Gold")
        return profile

    return app


app = create_app()
