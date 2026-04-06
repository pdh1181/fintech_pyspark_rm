#!/usr/bin/env bash
# scripts/run_all.sh — Run all 22 risk management jobs in dependency order
set -euo pipefail
DATE=${1:-$(date +%Y-%m-%d)}; ENV=${2:-dev}; MASTER=${SPARK_MASTER:-local[*]}
run() { echo "━━━ $1 [$DATE]"; spark-submit --master "$MASTER" --conf spark.sql.shuffle.partitions=50 "jobs/${1}.py" --date "$DATE" --env "$ENV"; }
# Raw ingestion
run rm_01_ingest_credit_scores
run rm_02_ingest_pd_lgd_models
run rm_03_ingest_stress_scenarios
run rm_04_ingest_operational_losses
run rm_05_ingest_risk_limits
# Credit risk curated
run rm_06_credit_score_enrichment
run rm_07_ecl_staging
run rm_08_ecl_calculation
# Market risk curated
run rm_09_var_daily
run rm_10_stressed_var
# Counterparty & concentration
run rm_11_counterparty_exposure
run rm_12_limit_utilisation
run rm_13_concentration_risk
run rm_14_liquidity_risk
run rm_15_operational_risk_analytics
# Analytics
run rm_16_rwa_calculation
run rm_17_stress_test
run rm_18_credit_migration
run rm_19_risk_appetite_framework
# Reporting
run rm_20_risk_dashboard
run rm_21_basel_report
run rm_22_icaap_report
echo "✅ All risk management jobs completed for $DATE"
