"""Cockpit interactif Streamlit « 1 clic » — Lakehouse Medallion, Data Catalogue & Reporting KYC.

Permet de visualiser en direct l'optimisation du pipeline Big Data :
  - Clic sur "Lancer un micro-batch" -> ingestion simulée Kafka -> nettoyage Silver/Quarantaine
    -> remplissage incrémental des 5 tables du schéma en étoile SQL -> mise à jour des KPIs KYC.

Lancement local :
    streamlit run app/streamlit_app.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.services.pipeline_service import LakehousePipelineService

SOURCE_CSV = PROJECT_ROOT / "data/sample/companies_house_sample.csv"
DB_PATH = PROJECT_ROOT / "data/gold/lakehouse_cockpit.sqlite"


st.set_page_config(
    page_title="Companies House Lakehouse Cockpit",
    page_icon="🏗️",
    layout="wide",
)


def get_service() -> LakehousePipelineService:
    return LakehousePipelineService(source_csv=SOURCE_CSV, db_path=DB_PATH)


service = get_service()
stats = service.get_stats()

# --- SIDEBAR : PILOTAGE 1 CLIC ---
st.sidebar.title("⚙️ Pilotage Lakehouse")
st.sidebar.caption("Simulation du flux automatisé **Kafka → PySpark → Gold SQL → Reporting KYC**")

batch_size = st.sidebar.slider(
    "Taille du micro-batch (lignes)",
    min_value=50,
    max_value=500,
    value=200,
    step=50,
)

col_b1, col_b2 = st.sidebar.columns(2)
if col_b1.button("▶ 1 micro-batch", type="primary", use_container_width=True):
    res = service.run_next_microbatch(batch_size=batch_size, source_mode="kafka_microbatch_sim")
    if res["status"] == "INGESTED":
        b = res["batch"]
        st.sidebar.success(
            f"Lot #{res['batch_id']} ingéré : {b['silver_rows']} Silver · {b['quarantine_rows']} rejet(s) "
            f"en {b['duration_ms']:.1f} ms ({b['throughput_rows_per_sec']:.0f} lignes/s)"
        )
    else:
        st.sidebar.info(res["message"])
    stats = service.get_stats()

if col_b2.button("⏩ Tout ingérer", use_container_width=True):
    res = service.run_all_remaining(batch_size=batch_size)
    st.sidebar.success(f"{res['batches_run']} lot(s) exécuté(s) — registre complet chargé en Gold.")
    stats = service.get_stats()

if st.sidebar.button("🔄 Réinitialiser l'entrepôt", use_container_width=True):
    stats = service.reset_warehouse()
    st.sidebar.warning("Entrepôt Gold & curseur de streaming réinitialisés.")

st.sidebar.divider()
progress = (stats["current_offset"] / stats["total_source_rows"]) if stats["total_source_rows"] else 0.0
st.sidebar.progress(min(progress, 1.0), text=f"Avancement : {stats['current_offset']} / {stats['total_source_rows']} lignes")
st.sidebar.caption(
    "Astuce : démarrez depuis 0 et cliquez plusieurs fois sur **▶ 1 micro-batch** pour voir "
    "les 5 tables du schéma en étoile, la quarantaine et les graphiques KYC se remplir en direct."
)

# --- HEADER ---
st.title("🏗️ Companies House — Cockpit Lakehouse & Data Catalogue")
st.markdown(
    "POC d'optimisation d'architecture Big Data **100 % open-source** (*Kafka · PySpark · Airflow · MySQL/SQLite*) "
    "pour l'ingestion automatisée, le contrôle qualité et le reporting KYC de registres d'entreprises."
)

tab1, tab2, tab3 = st.tabs([
    "🚀 Pilotage 1-Clic (Lakehouse)",
    "📚 Data Catalogue & Qualité",
    "📊 Reporting KYC & Recherche",
])

# === TAB 1 : PILOTAGE LAKEHOUSE ===
with tab1:
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Bronze ingéré", f"{stats['bronze_rows']:,}".replace(",", " "))
    k2.metric("Silver validé", f"{stats['silver_rows']:,}".replace(",", " "), f"{stats['valid_rate']*100:.1f} % conformes")
    k3.metric("Quarantaine (rejets)", f"{stats['quarantine_rows']}")
    k4.metric("Micro-batches exécutés", f"{stats['batches_executed']}")
    k5.metric("Débit moyen", f"{stats['avg_throughput_rows_per_sec']:,.0f} l/s".replace(",", " "))

    st.subheader("Remplissage en direct des 5 tables du Modèle en Étoile (couche Gold)")
    gold = stats["gold_tables"]
    g_cols = st.columns(5)
    table_labels = [
        ("dim_company", "Entités légales"),
        ("dim_address", "Adresses siège"),
        ("dim_sic_codes", "Activités SIC (unpivot)"),
        ("dim_previous_names", "Anciens noms KYC"),
        ("fact_company_filings", "Faits & Hypothèques"),
    ]
    for col, (tname, desc) in zip(g_cols, table_labels):
        col.metric(tname, f"{gold[tname]:,}".replace(",", " "), desc)

    history = service.repo.get_batch_history()
    if history:
        st.subheader("Historique des exécutions & observabilité (stress-test latence / débit)")
        hist_df = pd.DataFrame(history)
        c_left, c_right = st.columns([1.4, 1])
        with c_left:
            st.dataframe(
                hist_df[
                    [
                        "batch_id",
                        "source_mode",
                        "offset_start",
                        "offset_end",
                        "silver_rows",
                        "quarantine_rows",
                        "valid_rate",
                        "duration_ms",
                        "throughput_rows_per_sec",
                        "dq_status",
                    ]
                ],
                use_container_width=True,
                hide_index=True,
            )
        with c_right:
            chart_df = hist_df.set_index("batch_id")[["throughput_rows_per_sec"]]
            st.caption("Débit mesuré par micro-batch (lignes / seconde)")
            st.bar_chart(chart_df)
    else:
        st.info("Aucune donnée encore chargée en Gold. Cliquez sur **▶ 1 micro-batch** dans la barre latérale pour démarrer l'ingestion.")

# === TAB 2 : DATA CATALOGUE & GOUVERNANCE ===
with tab2:
    catalog = service.get_catalog()
    pre = catalog.get("source_precheck", {})
    st.subheader("1. Scan & Pré-check automatique du contrat source")
    p1, p2, p3, p4 = st.columns(4)
    p1.metric("Statut contrat", pre.get("status", "N/A"))
    p2.metric("Colonnes détectées", pre.get("column_count", 0))
    p3.metric("Lignes disponibles", pre.get("row_count", 0))
    nested = pre.get("detected_nested_groups", {})
    p4.metric("Colonnes imbriquées", sum(nested.values()) if nested else 0, "SIC + PreviousName + Mortgages")

    st.subheader("2. Dictionnaire centralisé des métadonnées (Meta_Field)")
    fields_df = pd.DataFrame(catalog["fields"])
    tag_filter = st.multiselect(
        "Filtrer par domaine de gouvernance",
        options=sorted(fields_df["governance_tag"].unique().tolist()),
        default=[],
    )
    if tag_filter:
        fields_df = fields_df[fields_df["governance_tag"].isin(tag_filter)]
    st.dataframe(fields_df, use_container_width=True, hide_index=True)

    st.subheader("3. Lignage des données (Data Lineage Bronze → Gold)")
    st.dataframe(pd.DataFrame(catalog["lineage"]), use_container_width=True, hide_index=True)

    st.subheader("4. Audit de la Quarantaine (table quarantine_rejects)")
    q_rows = service.repo.get_quarantine_rows(limit=100)
    if q_rows:
        st.dataframe(pd.DataFrame(q_rows), use_container_width=True, hide_index=True)
    else:
        st.success("Aucune anomalie isolée en quarantaine pour le moment.")

# === TAB 3 : REPORTING KYC & RECHERCHE ===
with tab3:
    if stats["silver_rows"] == 0:
        st.info("Ingérez au moins un micro-batch dans l'onglet Pilotage pour alimenter le reporting KYC.")
    else:
        analytics = service.repo.get_analytics_dashboard()
        mort = analytics["mortgage_summary"]
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Charges hypothécaires totales", int(mort["total_charges"] or 0))
        m2.metric("Hypothèques en cours (outstanding)", int(mort["total_outstanding"] or 0))
        m3.metric("Hypothèques levées (satisfied)", int(mort["total_satisfied"] or 0))
        m4.metric("Sociétés avec dette hypothécaire", int(mort["companies_with_outstanding"] or 0))

        ch1, ch2 = st.columns(2)
        with ch1:
            st.subheader("Statuts légaux (KYC)")
            st_df = pd.DataFrame(analytics["status_distribution"]).set_index("label")
            st.bar_chart(st_df)
        with ch2:
            st.subheader("Top 10 villes britanniques")
            tw_df = pd.DataFrame(analytics["top_towns"]).set_index("label")
            st.bar_chart(tw_df)

        ch3, ch4 = st.columns(2)
        with ch3:
            st.subheader("Top secteurs d'activité (codes SIC)")
            st.dataframe(pd.DataFrame(analytics["top_sic_sectors"]), use_container_width=True, hide_index=True)
        with ch4:
            st.subheader("Alertes KYC — Multi-renommages historiques")
            st.dataframe(pd.DataFrame(analytics["top_renamed_companies"]), use_container_width=True, hide_index=True)

        st.divider()
        st.subheader("🔎 Recherche d'entité dans l'entrepôt Gold")
        f1, f2, f3 = st.columns([2, 1, 1])
        q_text = f1.text_input("Nom ou numéro d'entreprise", placeholder="Ex: LIMITED, 08209948...")
        statuses = [""] + [r["label"] for r in analytics["status_distribution"]]
        q_status = f2.selectbox("Statut légal", statuses)
        q_town = f3.text_input("Ville (PostTown)", placeholder="Ex: LONDON")

        results = service.repo.search_companies(query=q_text, status=q_status, post_town=q_town, limit=30)
        res_df = pd.DataFrame(results)
        st.dataframe(res_df, use_container_width=True, hide_index=True)

        if results:
            chosen = st.selectbox(
                "Inspecter la fiche KYC complète d'une entreprise :",
                options=[f"{r['company_number']} — {r['company_name']}" for r in results],
            )
            chosen_num = chosen.split(" — ")[0]
            profile = service.repo.get_company_profile(chosen_num)
            if profile:
                col_p1, col_p2 = st.columns(2)
                with col_p1:
                    st.markdown("**Identité & Adresse**")
                    st.json({**profile["company"], **profile["address"]})
                with col_p2:
                    st.markdown("**Activités SIC & Historique des renommages**")
                    st.json({"sic_codes": profile["sic_codes"], "previous_names": profile["previous_names"]})
