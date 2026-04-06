# ⚠️ Risk Management PySpark Pipeline

Domain-isolated PySpark ETL pipeline for the **Risk Management** domain.
Covers credit risk (IFRS 9 ECL), market risk (VaR/SVaR), operational risk (AMA),
liquidity risk (LCR/NSFR), and regulatory capital (Basel III).

---

## Architecture & Data Flow

```
Retail Banking (loans, transactions, customer_360)
         │
         ▼
┌────────────────────────────────────────────────────┐
│            RISK MANAGEMENT PIPELINE                │
│                                                    │
│  RAW INGESTION        CURATED           ANALYTICS  │
│  ─────────────        ───────           ─────────  │
│  rm_01 credit scores ──► rm_06 enriched ──► rm_08 ECL     │
│  rm_02 PD/LGD models ──► rm_07 staging  ──► rm_16 RWA     │
│  rm_03 stress scen   ──► rm_09 VaR      ──► rm_17 stress  │
│  rm_04 op losses     ──► rm_10 SVaR     ──► rm_18 migr    │
│  rm_05 limits        ──► rm_11 cpty exp ──► rm_19 RAF     │
│                          rm_12 limits   ──► rm_20 dashbrd │
│                          rm_13 conc     ──► rm_21 Basel   │
│                          rm_14 liquidity──► rm_22 ICAAP   │
│                          rm_15 op risk             │
└────────────────────────────────────────────────────┘
         │
         ▼
 compliance  (reads ECL, RWA, Basel report)
 insurance   (reads RWA for solvency)
 accounting  (reads ECL for P&L provision)
```

---

## 📁 Structure

```
risk-management-pipeline/
├── jobs/
│   ├── rm_01_ingest_credit_scores.py
│   ├── rm_02_ingest_pd_lgd_models.py
│   ├── rm_03_ingest_stress_scenarios.py
│   ├── rm_04_ingest_operational_losses.py
│   ├── rm_05_ingest_risk_limits.py
│   ├── rm_06_credit_score_enrichment.py      ← writes MongoDB risk_snapshots
│   ├── rm_07_ecl_staging.py                  ← reads banking_db.curated.loans
│   ├── rm_08_ecl_calculation.py              ← SOURCE for compliance + accounting
│   ├── rm_09_var_daily.py
│   ├── rm_10_stressed_var.py
│   ├── rm_11_counterparty_exposure.py
│   ├── rm_12_limit_utilisation.py
│   ├── rm_13_concentration_risk.py
│   ├── rm_14_liquidity_risk.py               ← reads payments nostro positions
│   ├── rm_15_operational_risk_analytics.py
│   ├── rm_16_rwa_calculation.py              ← SOURCE for compliance + insurance
│   ├── rm_17_stress_test.py
│   ├── rm_18_credit_migration.py
│   ├── rm_19_risk_appetite_framework.py
│   ├── rm_20_risk_dashboard.py
│   ├── rm_21_basel_report.py                 ← SOURCE for compliance Basel P3
│   └── rm_22_icaap_report.py
├── shared/
│   ├── config/tables.py
│   └── utils/
│       ├── base_job.py
│       └── transforms.py
├── tests/unit/
├── scripts/run_all.sh
├── dags/risk_management_dag.py
├── Dockerfile
├── Makefile
└── requirements.txt
```

---

## 🔗 Cross-Domain Dependencies

| This job reads from | Source domain | Table |
|---------------------|---------------|-------|
| rm_06 | Retail Banking | `banking_db.curated.customer_360` |
| rm_07 | Retail Banking | `banking_db.curated.loans` ← **primary source** |
| rm_09 | Retail Banking | `banking_db.curated.transactions` |
| rm_11 | Retail Banking | `banking_db.curated.loans` |
| rm_13 | Retail Banking | `banking_db.curated.loans` |
| rm_14 | **Payments** | `payments_db.curated.nostro_positions` |
| rm_14 | Retail Banking | `banking_db.curated.deposits` |

| This job writes | Consumed by |
|----------------|-------------|
| `risk_db.analytics.ecl_ifrs9` | Compliance (IFRS9), Banking (loan perf), Accounting (P&L) |
| `risk_db.analytics.rwa_calculations` | Compliance (Basel), Insurance (solvency) |
| `risk_db.reporting.basel_report` | Compliance (Pillar 3 disclosure) |
| `risk_db.curated.credit_scores` | Compliance (risk ratings), Banking (customer 360) |
| `fintech.risk_snapshots` | MongoDB → real-time APIs |

---

## 📊 Job Summary (22 jobs)

| # | Job | Steps | Key Output |
|---|-----|-------|------------|
| rm_01 | IngestCreditScores | 14 | risk_db.raw.credit_scores |
| rm_02 | IngestPdLgdModels | 18 | risk_db.curated.pd_estimates |
| rm_03 | IngestStressScenarios | 13 | risk_db.raw.stress_scenarios |
| rm_04 | IngestOperationalLosses | 14 | risk_db.curated.operational_risk |
| rm_05 | IngestRiskLimits | 12 | risk_db.raw.risk_limits |
| rm_06 | CreditScoreEnrichment | 21 | risk_db.curated.credit_scores + MongoDB |
| rm_07 | EclStaging | **27** | risk_db.curated.ecl_staging |
| rm_08 | EclCalculation | 23 | risk_db.analytics.ecl_ifrs9 ← **cross-domain source** |
| rm_09 | VarDaily | 21 | risk_db.curated.var_daily |
| rm_10 | StressedVar | 18 | risk_db.curated.stressed_var |
| rm_11 | CounterpartyExposure | 23 | risk_db.curated.counterparty_exposure |
| rm_12 | LimitUtilisation | 17 | risk_db.curated.limit_utilisation |
| rm_13 | ConcentrationRisk | 18 | risk_db.curated.concentration_risk |
| rm_14 | LiquidityRisk | 18 | risk_db.curated.liquidity_risk |
| rm_15 | OperationalRiskAnalytics | 18 | risk_db.curated.operational_risk |
| rm_16 | RwaCalculation | 19 | risk_db.analytics.rwa_calculations ← **cross-domain source** |
| rm_17 | StressTest | 20 | risk_db.analytics.stress_test_results |
| rm_18 | CreditMigration | 18 | risk_db.analytics.credit_migration |
| rm_19 | RiskAppetiteFramework | 17 | risk_db.analytics.risk_appetite |
| rm_20 | RiskDashboard | 17 | risk_db.reporting.risk_dashboard |
| rm_21 | BaselReport | 18 | risk_db.reporting.basel_report ← **cross-domain source** |
| rm_22 | IcaapReport | 19 | risk_db.reporting.icaap_report |
