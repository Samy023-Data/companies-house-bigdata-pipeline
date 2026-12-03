"""Schémas explicites et règles métier de validation (UK Companies House)."""

from __future__ import annotations

import re

# Format officiel UK Companies House (8 chiffres ou préfixe 2 lettres + 6 chiffres/caractères)
COMPANY_NUMBER_REGEX = r"^[A-Z0-9]{6,10}$"
COMPANY_NUMBER_PATTERN = re.compile(COMPANY_NUMBER_REGEX)

DATE_FORMAT_SPARK = "dd/MM/yyyy"
DATE_FORMAT_PYTHON = "%d/%m/%Y"

VALID_COMPANY_STATUSES = frozenset({
    "Active",
    "Liquidation",
    "Active - Proposal to Strike off",
    "In Administration",
    "Live but Receiver Manager on at least one charge",
    "In Administration/Administrative Receiver",
    "In Administration/Receiver Manager",
    "Voluntary Arrangement",
    "Converted/Closed",
    "RECEIVERSHIP",
    "Dissolved",
})

# Liste ordonnée des 55 colonnes source
RAW_COLUMNS = [
    "CompanyName", "CompanyNumber",
    "RegAddress.CareOf", "RegAddress.POBox", "RegAddress.AddressLine1", "RegAddress.AddressLine2",
    "RegAddress.PostTown", "RegAddress.County", "RegAddress.Country", "RegAddress.PostCode",
    "CompanyCategory", "CompanyStatus", "CountryOfOrigin",
    "DissolutionDate", "IncorporationDate",
    "Accounts.AccountRefDay", "Accounts.AccountRefMonth", "Accounts.NextDueDate",
    "Accounts.LastMadeUpDate", "Accounts.AccountCategory",
    "Returns.NextDueDate", "Returns.LastMadeUpDate",
    "Mortgages.NumMortCharges", "Mortgages.NumMortOutstanding",
    "Mortgages.NumMortPartSatisfied", "Mortgages.NumMortSatisfied",
    "SICCode.SicText_1", "SICCode.SicText_2", "SICCode.SicText_3", "SICCode.SicText_4",
    "LimitedPartnerships.NumGenPartners", "LimitedPartnerships.NumLimPartners",
    "URI",
    "PreviousName_1.CONDATE", "PreviousName_1.CompanyName",
    "PreviousName_2.CONDATE", "PreviousName_2.CompanyName",
    "PreviousName_3.CONDATE", "PreviousName_3.CompanyName",
    "PreviousName_4.CONDATE", "PreviousName_4.CompanyName",
    "PreviousName_5.CONDATE", "PreviousName_5.CompanyName",
    "PreviousName_6.CONDATE", "PreviousName_6.CompanyName",
    "PreviousName_7.CONDATE", "PreviousName_7.CompanyName",
    "PreviousName_8.CONDATE", "PreviousName_8.CompanyName",
    "PreviousName_9.CONDATE", "PreviousName_9.CompanyName",
    "PreviousName_10.CONDATE", "PreviousName_10.CompanyName",
    "ConfStmtNextDueDate", "ConfStmtLastMadeUpDate",
]


def get_raw_spark_schema():
    """Retourne le StructType PySpark explicite (tous les champs lus en String en couche Bronze)."""
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType([StructField(col_name, StringType(), True) for col_name in RAW_COLUMNS])
