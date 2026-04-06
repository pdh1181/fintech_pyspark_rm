"""shared/config/tables.py — All tables for the Risk Management domain."""
from types import SimpleNamespace

# ── Risk Management tables ────────────────────────────────────────────────────
RAW = SimpleNamespace(
    CREDIT_SCORES   = "risk_db.raw.credit_scores",
    PD_MODELS       = "risk_db.raw.pd_models",
    LGD_MODELS      = "risk_db.raw.lgd_models",
    STRESS_SCENARIOS= "risk_db.raw.stress_scenarios",
    VAR_PARAMS      = "risk_db.raw.var_parameters",
    OP_LOSSES       = "risk_db.raw.operational_losses",
    RISK_LIMITS     = "risk_db.raw.risk_limits",
    CPTY_RATINGS    = "risk_db.raw.counterparty_ratings",
    COLLATERAL      = "risk_db.raw.collateral_values",
    SENSITIVITIES   = "risk_db.raw.sensitivity_data",
    SCENARIO_SHOCKS = "risk_db.raw.scenario_shocks",
)

CURATED = SimpleNamespace(
    CREDIT_SCORES   = "risk_db.curated.credit_scores",       # SOURCE for: compliance, banking
    ECL_STAGING     = "risk_db.curated.ecl_staging",
    PD_ESTIMATES    = "risk_db.curated.pd_estimates",
    LGD_ESTIMATES   = "risk_db.curated.lgd_estimates",
    VAR_DAILY       = "risk_db.curated.var_daily",
    STRESSED_VAR    = "risk_db.curated.stressed_var",
    OP_RISK         = "risk_db.curated.operational_risk",
    CPTY_EXPOSURE   = "risk_db.curated.counterparty_exposure",
    LIMIT_UTIL      = "risk_db.curated.limit_utilisation",
    CONC_RISK       = "risk_db.curated.concentration_risk",
    LIQUIDITY_RISK  = "risk_db.curated.liquidity_risk",
)

ANALYTICS = SimpleNamespace(
    ECL_IFRS9       = "risk_db.analytics.ecl_ifrs9",          # SOURCE for: compliance IFRS9, banking loan perf
    VAR_BREACHES    = "risk_db.analytics.var_breaches",
    STRESS_RESULTS  = "risk_db.analytics.stress_test_results",
    RWA             = "risk_db.analytics.rwa_calculations",    # SOURCE for: compliance Basel, insurance solvency
    CREDIT_MIGR     = "risk_db.analytics.credit_migration",
    RISK_APPETITE   = "risk_db.analytics.risk_appetite",
    CPTY_RISK       = "risk_db.analytics.counterparty_risk",
)

REPORTING = SimpleNamespace(
    RISK_DASHBOARD  = "risk_db.reporting.risk_dashboard",
    BASEL_REPORT    = "risk_db.reporting.basel_report",        # SOURCE for: compliance Basel Pillar 3
    ICAAP_REPORT    = "risk_db.reporting.icaap_report",
    STRESS_REPORT   = "risk_db.reporting.stress_report",
)

# ── Cross-domain reads (from other domains) ───────────────────────────────────
CROSS = SimpleNamespace(
    BANKING_LOANS   = "banking_db.curated.loans",             # FROM: retail_banking
    BANKING_TXN     = "banking_db.curated.transactions",      # FROM: retail_banking
    BANKING_ACCTS   = "banking_db.curated.accounts",          # FROM: retail_banking
    BANKING_CUST360 = "banking_db.curated.customer_360",      # FROM: retail_banking
    NOSTRO          = "payments_db.curated.nostro_positions",  # FROM: payments
    DEPOSITS        = "banking_db.curated.deposits",           # FROM: retail_banking
)

# ── Reference ─────────────────────────────────────────────────────────────────
REF = SimpleNamespace(
    CURRENCIES      = "reference_db.ref.currencies",
    FX_RATES        = "reference_db.ref.exchange_rates_eod",
    COUNTERPARTIES  = "reference_db.ref.counterparties",
    INDUSTRY        = "reference_db.ref.industry_codes",
    LEGAL_ENTITIES  = "reference_db.ref.legal_entities",
)

# ── MongoDB ───────────────────────────────────────────────────────────────────
MONGO = SimpleNamespace(
    RISK_SNAPSHOTS  = "fintech.risk_snapshots",    # Written by credit score enrichment
    CUST_PROFILES   = "fintech.customer_profiles", # Read from retail banking
)
