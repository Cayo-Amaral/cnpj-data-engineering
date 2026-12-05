from pathlib import Path

# Root data directory
BASE_PATH = Path("/opt/airflow/data")

# Data lake layers
BRONZE_PATH = BASE_PATH / "bronze"
SILVER_PATH = BASE_PATH / "silver"
GOLD_PATH = BASE_PATH / "gold"

# Gold companies tables
GOLD_COMPANIES_PATH = GOLD_PATH / "companies"

GOLD_COMPANIES_BY_SIZE = GOLD_COMPANIES_PATH / "companies_by_size"
GOLD_COMPANIES_BY_LEGAL_NATURE = GOLD_COMPANIES_PATH / "companies_by_legal_nature"
GOLD_CAPITAL_BY_SIZE = GOLD_COMPANIES_PATH / "capital_by_size"
GOLD_COMPANIES_BY_SIZE_AND_LEGAL_NATURE = (
    GOLD_COMPANIES_PATH / "companies_by_size_and_legal_nature"
)

# Gold establishments tables
GOLD_ESTABLISHMENTS_PATH = GOLD_PATH / "establishments"

GOLD_ESTABLISHMENTS_BY_UF = GOLD_ESTABLISHMENTS_PATH / "establishments_by_uf"
GOLD_ESTABLISHMENTS_BY_STATUS = GOLD_ESTABLISHMENTS_PATH / "establishments_by_status"
GOLD_ESTABLISHMENTS_BY_CNAE = GOLD_ESTABLISHMENTS_PATH / "establishments_by_cnae"

# Gold partners tables
GOLD_PARTNERS_PATH = GOLD_PATH / "partners"

GOLD_PARTNERS_BY_QUALIFICATION = GOLD_PARTNERS_PATH / "partners_by_qualification"
GOLD_PARTNERS_BY_AGE_RANGE = GOLD_PARTNERS_PATH / "partners_by_age_range"

# Gold integrated tables
GOLD_INTEGRATED_PATH = GOLD_PATH / "integrated"

GOLD_ESTABLISHMENTS_BY_COMPANY_SIZE = (
    GOLD_INTEGRATED_PATH / "establishments_by_company_size"
)
GOLD_PARTNERS_BY_COMPANY_SIZE = GOLD_INTEGRATED_PATH / "partners_by_company_size"

# Data quality quarantine
QUARANTINE_PATH = BASE_PATH / "quarantine"
QUARANTINE_ESTABLISHMENTS_PATH = (
    QUARANTINE_PATH / "establishments"
)
