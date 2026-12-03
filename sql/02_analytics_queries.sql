-- =============================================================================
-- Requêtes SQL analytiques métier sur le Modèle en Étoile (Gold Layer)
-- =============================================================================

-- 1. Répartition des entreprises par statut légal (Active, Liquidation, etc.)
SELECT
    company_status,
    COUNT(*) AS nb_companies,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS share_pct
FROM dim_company
GROUP BY company_status
ORDER BY nb_companies DESC;

-- 2. Top 10 des secteurs d'activité (codes SIC principaux)
SELECT
    s.sic_code,
    s.sic_description,
    COUNT(DISTINCT s.company_number) AS nb_companies
FROM dim_sic_codes s
WHERE s.sic_rank = 1
GROUP BY s.sic_code, s.sic_description
ORDER BY nb_companies DESC
LIMIT 10;

-- 3. Top 10 des villes concentrant le plus d'entreprises actives
SELECT
    a.post_town,
    COUNT(*) AS active_companies
FROM dim_address a
JOIN dim_company c ON c.company_number = a.company_number
WHERE c.company_status = 'Active'
  AND a.post_town IS NOT NULL
  AND a.post_town <> ''
GROUP BY a.post_town
ORDER BY active_companies DESC
LIMIT 10;

-- 4. Taux de liquidation / radiation par catégorie juridique
SELECT
    company_category,
    COUNT(*) AS total,
    SUM(CASE WHEN company_status <> 'Active' THEN 1 ELSE 0 END) AS non_active,
    ROUND(
        SUM(CASE WHEN company_status <> 'Active' THEN 1 ELSE 0 END) * 100.0 / COUNT(*),
        2
    ) AS non_active_pct
FROM dim_company
GROUP BY company_category
HAVING COUNT(*) >= 10
ORDER BY non_active_pct DESC;

-- 5. Entreprises ayant le plus changé de dénomination sociale (conformité / KYC)
SELECT
    c.company_number,
    c.company_name,
    c.company_status,
    COUNT(p.previous_name_id) AS nb_name_changes,
    MIN(p.change_date) AS first_change_date,
    MAX(p.change_date) AS last_change_date
FROM dim_company c
JOIN dim_previous_names p ON p.company_number = c.company_number
GROUP BY c.company_number, c.company_name, c.company_status
ORDER BY nb_name_changes DESC, last_change_date DESC
LIMIT 15;

-- 6. Dynamique de création d'entreprises par année d'immatriculation
SELECT
    YEAR(f.incorporation_date) AS incorporation_year,
    COUNT(*) AS nb_created
FROM fact_company_filings f
WHERE f.incorporation_date IS NOT NULL
GROUP BY YEAR(f.incorporation_date)
ORDER BY incorporation_year DESC
LIMIT 20;

-- 7. Entreprises actives avec charges hypothécaires en cours (analyse de risque)
SELECT
    c.company_number,
    c.company_name,
    a.post_town,
    f.num_mort_charges,
    f.num_mort_outstanding
FROM fact_company_filings f
JOIN dim_company c ON c.company_number = f.company_number
LEFT JOIN dim_address a ON a.company_number = f.company_number
WHERE c.company_status = 'Active'
  AND f.num_mort_outstanding > 0
ORDER BY f.num_mort_outstanding DESC
LIMIT 20;
