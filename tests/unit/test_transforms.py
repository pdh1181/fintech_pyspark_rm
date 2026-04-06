"""tests/unit/test_transforms.py — Unit tests for risk management transforms."""
import pytest, sys
sys.path.insert(0,".")
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from shared.utils.transforms import (
    compute_pd, compute_lgd, compute_ead, compute_ecl_12m, compute_ecl_lifetime,
    stage_provision, compute_rwa, compute_cet1_ratio, compute_lcr,
    dpd, dpd_bucket, ecl_stage, credit_grade, risk_tier, compute_concentration_hhi,
    transition_matrix_label, apply_stress_shock,
)

@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[2]").appName("test-rm")\
        .config("spark.sql.shuffle.partitions","2").config("spark.ui.enabled","false").getOrCreate()
    yield s; s.stop()

# ── compute_pd ────────────────────────────────────────────
def test_compute_pd_high_score(spark):
    df = spark.createDataFrame([(800.0,)],["credit_score"])
    result = compute_pd(df).collect()[0]["pd_estimate"]
    assert float(result) < 0.1   # high score → low PD

def test_compute_pd_low_score(spark):
    df = spark.createDataFrame([(400.0,)],["credit_score"])
    result = compute_pd(df).collect()[0]["pd_estimate"]
    assert float(result) > 0.4   # low score → high PD

def test_compute_pd_boundary_650(spark):
    df = spark.createDataFrame([(650.0,)],["credit_score"])
    result = compute_pd(df).collect()[0]["pd_estimate"]
    assert abs(float(result) - 0.5) < 0.01   # logistic midpoint

# ── compute_lgd ───────────────────────────────────────────
def test_compute_lgd_low_ltv(spark):
    df = spark.createDataFrame([(0.50,)],["ltv_ratio"])
    result = compute_lgd(df).collect()[0]["lgd_estimate"]
    assert float(result) == pytest.approx(0.20)

def test_compute_lgd_high_ltv(spark):
    df = spark.createDataFrame([(0.99,)],["ltv_ratio"])
    result = compute_lgd(df).collect()[0]["lgd_estimate"]
    assert float(result) == pytest.approx(0.70)

# ── compute_ead ───────────────────────────────────────────
def test_compute_ead_equals_balance(spark):
    df = spark.createDataFrame([(100_000.0,)],["outstanding_balance"])
    result = compute_ead(df).collect()[0]["ead_amount"]
    assert float(result) == pytest.approx(100_000.0)

# ── compute_ecl_12m ───────────────────────────────────────
def test_ecl_12m_formula(spark):
    df = spark.createDataFrame([(0.05, 0.40, 100_000.0)],["pd_estimate","lgd_estimate","ead_amount"])
    result = compute_ecl_12m(df).collect()[0]["ecl_12m"]
    assert float(result) == pytest.approx(2_000.0)  # 0.05 × 0.40 × 100k

# ── stage_provision ───────────────────────────────────────
def test_stage1_uses_ecl_12m(spark):
    df = spark.createDataFrame([(1, 500.0, 1500.0)],["ecl_stage","ecl_12m","ecl_lifetime"])
    result = stage_provision(df).collect()[0]["provision_amount"]
    assert float(result) == pytest.approx(500.0)

def test_stage3_uses_ecl_lifetime(spark):
    df = spark.createDataFrame([(3, 500.0, 1500.0)],["ecl_stage","ecl_12m","ecl_lifetime"])
    result = stage_provision(df).collect()[0]["provision_amount"]
    assert float(result) == pytest.approx(1500.0)

# ── compute_cet1_ratio ────────────────────────────────────
def test_cet1_above_minimum(spark):
    df = spark.createDataFrame([(90.0, 1000.0)],["cet1_capital","risk_weighted_assets"])
    result = compute_cet1_ratio(df).collect()[0]
    assert float(result["cet1_ratio"]) == pytest.approx(0.09)
    assert result["meets_min_cet1"] == True

def test_cet1_below_minimum(spark):
    df = spark.createDataFrame([(40.0, 1000.0)],["cet1_capital","risk_weighted_assets"])
    result = compute_cet1_ratio(df).collect()[0]
    assert result["meets_min_cet1"] == False

# ── compute_lcr ───────────────────────────────────────────
def test_lcr_compliant(spark):
    df = spark.createDataFrame([(150.0, 100.0)],["hqla_total","net_cash_outflows_30d"])
    result = compute_lcr(df).collect()[0]
    assert float(result["lcr"]) == pytest.approx(1.5)
    assert result["lcr_compliant"] == True

def test_lcr_non_compliant(spark):
    df = spark.createDataFrame([(80.0, 100.0)],["hqla_total","net_cash_outflows_30d"])
    result = compute_lcr(df).collect()[0]
    assert result["lcr_compliant"] == False

# ── ecl_stage ─────────────────────────────────────────────
def test_ecl_stage_assignment(spark):
    data = [(0,1),(35,2),(95,3)]
    df = spark.createDataFrame(data, ["days_past_due","expected_stage"])
    result = ecl_stage(df).select("days_past_due","ecl_stage").collect()
    for r in result:
        expected = {0:1, 35:2, 95:3}[r["days_past_due"]]
        assert r["ecl_stage"] == expected

# ── credit_grade ──────────────────────────────────────────
def test_credit_grade_aaa(spark):
    df = spark.createDataFrame([(0.0005,)],["pd_estimate"])
    assert credit_grade(df,"pd_estimate").collect()[0]["credit_grade"] == "AAA"

def test_credit_grade_default(spark):
    df = spark.createDataFrame([(0.25,)],["pd_estimate"])
    assert credit_grade(df,"pd_estimate").collect()[0]["credit_grade"] == "D"

# ── transition_matrix_label ───────────────────────────────
def test_migration_stable(spark):
    df = spark.createDataFrame([("BBB","BBB")],["prev_grade","credit_grade"])
    assert transition_matrix_label(df).collect()[0]["migration_direction"] == "STABLE"

def test_migration_defaulted(spark):
    df = spark.createDataFrame([("BB","D")],["prev_grade","credit_grade"])
    assert transition_matrix_label(df).collect()[0]["migration_direction"] == "DEFAULTED"
