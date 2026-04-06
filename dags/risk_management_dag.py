"""dags/risk_management_dag.py — Airflow DAG for Risk Management pipeline."""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

ARGS = {"owner":"data-engineering","retries":2,"retry_delay":timedelta(minutes=5),"email_on_failure":True,"email":["risk-alerts@fintech.internal"]}
CONF = {"spark.sql.shuffle.partitions":"200","spark.sql.adaptive.enabled":"true"}

with DAG("risk_management_pipeline", default_args=ARGS, schedule_interval="0 3 * * *",
         start_date=datetime(2024,1,1), catchup=False, tags=["risk","fintech","daily"]) as dag:
    def J(name): return SparkSubmitOperator(task_id=name, application=f"jobs/{name}.py",
        application_args=["--date","{{ ds }}","--env","prod"], conf=CONF)
    t01=J("rm_01_ingest_credit_scores"); t02=J("rm_02_ingest_pd_lgd_models")
    t03=J("rm_03_ingest_stress_scenarios"); t04=J("rm_04_ingest_operational_losses")
    t05=J("rm_05_ingest_risk_limits"); t06=J("rm_06_credit_score_enrichment")
    t07=J("rm_07_ecl_staging"); t08=J("rm_08_ecl_calculation")
    t09=J("rm_09_var_daily"); t10=J("rm_10_stressed_var")
    t11=J("rm_11_counterparty_exposure"); t12=J("rm_12_limit_utilisation")
    t13=J("rm_13_concentration_risk"); t14=J("rm_14_liquidity_risk")
    t15=J("rm_15_operational_risk_analytics"); t16=J("rm_16_rwa_calculation")
    t17=J("rm_17_stress_test"); t18=J("rm_18_credit_migration")
    t19=J("rm_19_risk_appetite_framework"); t20=J("rm_20_risk_dashboard")
    t21=J("rm_21_basel_report"); t22=J("rm_22_icaap_report")

    [t01,t02] >> t06; t06 >> t07; t07 >> t08
    [t01,t03] >> t09; t09 >> t10
    [t02,t05] >> t11; t11 >> [t12,t13]
    t14.set_upstream([t05]); t04 >> t15
    [t08,t11,t13,t14,t15] >> t16
    [t10,t16] >> t17; t06 >> t18; [t16,t12] >> t19
    [t08,t09] >> t20; [t16,t17] >> t21; [t19,t17] >> t22
