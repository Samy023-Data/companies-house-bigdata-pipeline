-- =============================================================================
-- Modèle en Étoile (Gold Layer) — Registre d'entreprises (UK Companies House)
-- SGBD cible : MySQL 8.0+
-- =============================================================================

CREATE DATABASE IF NOT EXISTS companies_dw
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE companies_dw;

-- 1. Dimension Entreprise (attributs descriptifs et statut légal)
CREATE TABLE IF NOT EXISTS dim_company (
    company_number            VARCHAR(16)  NOT NULL,
    company_name              VARCHAR(255) NOT NULL,
    company_category          VARCHAR(128),
    company_status            VARCHAR(100) NOT NULL,
    country_of_origin         VARCHAR(100),
    account_category          VARCHAR(64),
    company_uri               VARCHAR(255),
    PRIMARY KEY (company_number),
    INDEX idx_company_status (company_status),
    INDEX idx_company_country (country_of_origin),
    INDEX idx_company_category (company_category)
) ENGINE=InnoDB;

-- 2. Dimension Adresse enregistrée
CREATE TABLE IF NOT EXISTS dim_address (
    company_number            VARCHAR(16)  NOT NULL,
    care_of                   VARCHAR(128),
    po_box                    VARCHAR(64),
    address_line_1            VARCHAR(255),
    address_line_2            VARCHAR(255),
    post_town                 VARCHAR(128),
    county                    VARCHAR(128),
    country                   VARCHAR(100),
    post_code                 VARCHAR(32),
    PRIMARY KEY (company_number),
    INDEX idx_address_town (post_town),
    INDEX idx_address_postcode (post_code),
    CONSTRAINT fk_address_company
        FOREIGN KEY (company_number) REFERENCES dim_company(company_number)
        ON DELETE CASCADE
) ENGINE=InnoDB;

-- 3. Dimension Activités économiques (codes SIC normalisés : 1 ligne par code SIC)
CREATE TABLE IF NOT EXISTS dim_sic_codes (
    sic_id                    BIGINT       NOT NULL AUTO_INCREMENT,
    company_number            VARCHAR(16)  NOT NULL,
    sic_rank                  TINYINT      NOT NULL,
    sic_code                  VARCHAR(16),
    sic_description           VARCHAR(255) NOT NULL,
    PRIMARY KEY (sic_id),
    UNIQUE KEY uq_company_sic_rank (company_number, sic_rank),
    INDEX idx_sic_code (sic_code),
    CONSTRAINT fk_sic_company
        FOREIGN KEY (company_number) REFERENCES dim_company(company_number)
        ON DELETE CASCADE
) ENGINE=InnoDB;

-- 4. Dimension Historique des changements de dénomination (PreviousName_1..10)
CREATE TABLE IF NOT EXISTS dim_previous_names (
    previous_name_id          BIGINT       NOT NULL AUTO_INCREMENT,
    company_number            VARCHAR(16)  NOT NULL,
    change_rank               TINYINT      NOT NULL,
    change_date               DATE,
    previous_company_name     VARCHAR(255) NOT NULL,
    PRIMARY KEY (previous_name_id),
    UNIQUE KEY uq_company_prev_rank (company_number, change_rank),
    INDEX idx_prev_change_date (change_date),
    CONSTRAINT fk_prevname_company
        FOREIGN KEY (company_number) REFERENCES dim_company(company_number)
        ON DELETE CASCADE
) ENGINE=InnoDB;

-- 5. Table de Faits : Cycle de vie, obligations déclaratives et hypothèques
CREATE TABLE IF NOT EXISTS fact_company_filings (
    company_number            VARCHAR(16)  NOT NULL,
    incorporation_date        DATE,
    dissolution_date          DATE,
    accounts_ref_day          TINYINT,
    accounts_ref_month        TINYINT,
    accounts_next_due_date    DATE,
    accounts_last_made_up     DATE,
    returns_next_due_date     DATE,
    returns_last_made_up      DATE,
    conf_stmt_next_due_date   DATE,
    conf_stmt_last_made_up    DATE,
    num_mort_charges          INT          DEFAULT 0,
    num_mort_outstanding      INT          DEFAULT 0,
    num_mort_part_satisfied   INT          DEFAULT 0,
    num_mort_satisfied        INT          DEFAULT 0,
    num_gen_partners          INT          DEFAULT 0,
    num_lim_partners          INT          DEFAULT 0,
    loaded_at                 TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (company_number),
    INDEX idx_fact_incorp_date (incorporation_date),
    CONSTRAINT fk_fact_company
        FOREIGN KEY (company_number) REFERENCES dim_company(company_number)
        ON DELETE CASCADE
) ENGINE=InnoDB;
