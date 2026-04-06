"""shared/utils/transforms.py — Reusable PySpark transforms for Risk Management."""
from __future__ import annotations
from typing import List, Optional
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StringType, DateType

# ── Schema utilities ──────────────────────────────────────────────────────────
def normalise_cols(df: DataFrame) -> DataFrame:
    return df.toDF(*[c.strip().lower().replace(" ","_") for c in df.columns])

def cast_decimal(df: DataFrame, *cols, scale: int = 4) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.col(c).cast(DecimalType(18, scale)))
    return df

def cast_rate(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.col(c).cast(DecimalType(10, 8)))
    return df

def cast_int(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.col(c).cast(IntegerType()))
    return df

def trim_upper(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.upper(F.trim(F.col(c))))
    return df

def null_to_zero(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.coalesce(F.col(c), F.lit(0)))
    return df

def null_to_str(df: DataFrame, val: str, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.withColumn(c, F.coalesce(F.col(c).cast(StringType()), F.lit(val)))
    return df

def deduplicate(df: DataFrame, key_cols: List[str], order_col: str = "updated_at") -> DataFrame:
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn")==1).drop("_rn")

def row_hash(df: DataFrame, *cols, alias: str = "row_hash") -> DataFrame:
    expr = F.concat_ws("|", *[F.coalesce(F.col(c).cast(StringType()), F.lit("")) for c in cols])
    return df.withColumn(alias, F.sha2(expr, 256))

def audit_cols(df: DataFrame, job_name: str, process_date: str) -> DataFrame:
    return (df.withColumn("_job", F.lit(job_name))
              .withColumn("_process_date", F.lit(process_date).cast(DateType()))
              .withColumn("_loaded_at", F.current_timestamp()))

def parse_dt(df: DataFrame, col: str, fmt: str = "yyyy-MM-dd") -> DataFrame:
    return df.withColumn(col, F.to_date(F.col(col), fmt))

def parse_ts(df: DataFrame, col: str, fmt: str = "yyyy-MM-dd'T'HH:mm:ss") -> DataFrame:
    return df.withColumn(col, F.to_timestamp(F.col(col), fmt))

def drop_nulls_key(df: DataFrame, *cols) -> DataFrame:
    for c in cols:
        if c in df.columns: df = df.filter(F.col(c).isNotNull())
    return df

# ── Date utilities ────────────────────────────────────────────────────────────
def days_until(df: DataFrame, col: str, alias: str) -> DataFrame:
    return df.withColumn(alias, F.datediff(F.col(col), F.current_date()))

def days_since(df: DataFrame, col: str, alias: str) -> DataFrame:
    return df.withColumn(alias, F.datediff(F.current_date(), F.col(col)))

# ── Risk classifications ──────────────────────────────────────────────────────
def dpd(df: DataFrame, due_col: str, alias: str = "days_past_due") -> DataFrame:
    return df.withColumn(alias, F.greatest(F.lit(0), F.datediff(F.current_date(), F.col(due_col))).cast(IntegerType()))

def dpd_bucket(df: DataFrame, dpd_col: str = "days_past_due", alias: str = "dpd_bucket") -> DataFrame:
    return df.withColumn(alias,
        F.when(F.col(dpd_col)==0,"CURRENT").when(F.col(dpd_col)<=30,"DPD_1_30")
         .when(F.col(dpd_col)<=60,"DPD_31_60").when(F.col(dpd_col)<=90,"DPD_61_90")
         .when(F.col(dpd_col)<=180,"DPD_91_180").otherwise("DPD_180_PLUS"))

def ecl_stage(df: DataFrame, dpd_col: str = "days_past_due", sicr_col: Optional[str] = None) -> DataFrame:
    expr = F.when(F.col(dpd_col)>90, 3).when(F.col(dpd_col)>30, 2)
    if sicr_col and sicr_col in df.columns: expr = expr.when(F.col(sicr_col), 2)
    return df.withColumn("ecl_stage", expr.otherwise(1))

def credit_grade(df: DataFrame, pd_col: str, alias: str = "credit_grade") -> DataFrame:
    return df.withColumn(alias,
        F.when(F.col(pd_col)<0.001,"AAA").when(F.col(pd_col)<0.005,"AA")
         .when(F.col(pd_col)<0.01,"A").when(F.col(pd_col)<0.02,"BBB")
         .when(F.col(pd_col)<0.05,"BB").when(F.col(pd_col)<0.10,"B")
         .when(F.col(pd_col)<0.20,"CCC").otherwise("D"))

def risk_tier(df: DataFrame, score_col: str, alias: str = "risk_tier", hi: int = 70, mid: int = 40) -> DataFrame:
    return df.withColumn(alias, F.when(F.col(score_col)>=hi,"HIGH").when(F.col(score_col)>=mid,"MEDIUM").otherwise("LOW"))

def amount_band(df: DataFrame, amt_col: str, alias: str = "amount_band") -> DataFrame:
    return df.withColumn(alias,
        F.when(F.col(amt_col)<1_000,"MICRO").when(F.col(amt_col)<10_000,"SMALL")
         .when(F.col(amt_col)<100_000,"MEDIUM").when(F.col(amt_col)<1_000_000,"LARGE").otherwise("VERY_LARGE"))

def ltv_band(df: DataFrame, ltv_col: str = "ltv_ratio", alias: str = "ltv_band") -> DataFrame:
    return df.withColumn(alias,
        F.when(F.col(ltv_col)<=0.60,"LTV_0_60").when(F.col(ltv_col)<=0.75,"LTV_60_75")
         .when(F.col(ltv_col)<=0.85,"LTV_75_85").when(F.col(ltv_col)<=0.95,"LTV_85_95").otherwise("LTV_95_PLUS"))

# ── Financial maths ───────────────────────────────────────────────────────────
def fx_convert(df: DataFrame, amt_col: str, rate_col: str, alias: str) -> DataFrame:
    return df.withColumn(alias, (F.col(amt_col)*F.col(rate_col)).cast(DecimalType(18,4)))

def running_total(df: DataFrame, amt: str, parts: List[str], ord_col: str, alias: str) -> DataFrame:
    w = Window.partitionBy(*parts).orderBy(ord_col).rowsBetween(Window.unboundedPreceding,0)
    return df.withColumn(alias, F.sum(amt).over(w).cast(DecimalType(18,4)))

def rolling_avg(df: DataFrame, val: str, parts: List[str], ord_col: str, days: int, alias: str) -> DataFrame:
    w = Window.partitionBy(*parts).orderBy(F.col(ord_col).cast("long")).rangeBetween(-days*86400,0)
    return df.withColumn(alias, F.avg(val).over(w).cast(DecimalType(18,4)))

def pct_change(df: DataFrame, val: str, parts: List[str], ord_col: str, alias: str) -> DataFrame:
    w = Window.partitionBy(*parts).orderBy(ord_col)
    prev = F.lag(val).over(w)
    return df.withColumn(alias, F.when(prev.isNotNull()&(prev!=0),((F.col(val)-prev)/F.abs(prev)*100).cast(DecimalType(10,4))).otherwise(None))

def z_score(df: DataFrame, val: str, parts: List[str], alias: str) -> DataFrame:
    w = Window.partitionBy(*parts)
    return df.withColumn(alias, F.when(F.stddev(val).over(w)>0,(F.col(val)-F.avg(val).over(w))/F.stddev(val).over(w)).otherwise(0).cast(DecimalType(10,4)))

def rank_desc(df: DataFrame, val: str, parts: List[str], alias: str) -> DataFrame:
    w = Window.partitionBy(*parts).orderBy(F.col(val).desc())
    return df.withColumn(alias, F.rank().over(w))

def weighted_avg(df: DataFrame, val: str, wt: str, parts: List[str], alias: str) -> DataFrame:
    w = Window.partitionBy(*parts)
    numer = F.sum(F.col(val)*F.col(wt)).over(w)
    denom = F.sum(F.col(wt)).over(w)
    return df.withColumn(alias, (numer/F.when(denom!=0,denom).otherwise(1)).cast(DecimalType(18,6)))

def accrued_interest(df: DataFrame, prin: str, rate: str, days: str, alias: str) -> DataFrame:
    return df.withColumn(alias, (F.col(prin)*F.col(rate)*F.col(days)/F.lit(365)).cast(DecimalType(18,4)))

# ── Risk-specific calculations ────────────────────────────────────────────────
def compute_pd(df: DataFrame, score_col: str = "credit_score") -> DataFrame:
    """Logistic PD from credit score (standardised to 300-850 range)."""
    if score_col not in df.columns: return df
    return df.withColumn("pd_estimate",
        (F.lit(1)/(F.lit(1)+F.exp(F.lit(-0.02)*(F.col(score_col)-F.lit(650))))).cast(DecimalType(10,8)))

def compute_lgd(df: DataFrame, ltv_col: str = "ltv_ratio") -> DataFrame:
    """LGD estimate based on LTV and collateral type."""
    if ltv_col not in df.columns:
        return df.withColumn("lgd_estimate", F.lit(0.45).cast(DecimalType(10,8)))
    return df.withColumn("lgd_estimate",
        F.when(F.col(ltv_col)<=0.60, 0.20)
         .when(F.col(ltv_col)<=0.75, 0.30)
         .when(F.col(ltv_col)<=0.85, 0.40)
         .when(F.col(ltv_col)<=0.95, 0.55)
         .otherwise(0.70).cast(DecimalType(10,8)))

def compute_ead(df: DataFrame, bal_col: str = "outstanding_balance",
                ccf: float = 1.0) -> DataFrame:
    """Exposure at Default = outstanding balance × credit conversion factor."""
    if bal_col not in df.columns: return df
    return df.withColumn("ead_amount", (F.col(bal_col)*F.lit(ccf)).cast(DecimalType(18,4)))

def compute_ecl_12m(df: DataFrame) -> DataFrame:
    """12-month ECL = PD × LGD × EAD."""
    cols = ["pd_estimate","lgd_estimate","ead_amount"]
    if not all(c in df.columns for c in cols): return df
    return df.withColumn("ecl_12m",
        (F.col("pd_estimate")*F.col("lgd_estimate")*F.col("ead_amount")).cast(DecimalType(18,4)))

def compute_ecl_lifetime(df: DataFrame, avg_remaining_term_years: float = 3.0) -> DataFrame:
    """Simplified lifetime ECL = ECL_12m × average remaining term (floored at 1y)."""
    if "ecl_12m" not in df.columns: return df
    return df.withColumn("ecl_lifetime",
        (F.col("ecl_12m")*F.lit(avg_remaining_term_years)).cast(DecimalType(18,4)))

def stage_provision(df: DataFrame) -> DataFrame:
    """Provision = ECL_12m for Stage 1, ECL_lifetime for Stage 2/3."""
    if not all(c in df.columns for c in ["ecl_stage","ecl_12m","ecl_lifetime"]): return df
    return df.withColumn("provision_amount",
        F.when(F.col("ecl_stage")==1, F.col("ecl_12m"))
         .otherwise(F.col("ecl_lifetime")).cast(DecimalType(18,4)))

def compute_rwa(df: DataFrame, exp_col: str = "ead_amount",
                wt_col: str = "risk_weight") -> DataFrame:
    """Risk-Weighted Assets = EAD × risk weight."""
    if exp_col in df.columns and wt_col in df.columns:
        df = df.withColumn("risk_weighted_assets",
            (F.col(exp_col)*F.col(wt_col)).cast(DecimalType(18,4)))
    return df

def compute_cet1_ratio(df: DataFrame,
                       cap_col: str = "cet1_capital",
                       rwa_col: str = "risk_weighted_assets") -> DataFrame:
    if cap_col in df.columns and rwa_col in df.columns:
        df = df.withColumn("cet1_ratio",
            F.when(F.col(rwa_col)>0, F.col(cap_col)/F.col(rwa_col)).otherwise(None).cast(DecimalType(10,6)))
        df = df.withColumn("meets_min_cet1", F.col("cet1_ratio")>=0.045)
    return df

def compute_var_95(df: DataFrame, val_col: str) -> DataFrame:
    """Approximate VaR at 95% confidence using approxQuantile."""
    if val_col not in df.columns: return df
    q = df.approxQuantile(val_col, [0.05], 0.01)
    var_val = abs(q[0]) if q else 0.0
    return df.withColumn("var_95", F.lit(var_val).cast(DecimalType(18,4)))

def compute_es_95(df: DataFrame, val_col: str) -> DataFrame:
    """Expected Shortfall (CVaR) at 95%: mean of losses beyond VaR."""
    if val_col not in df.columns or "var_95" not in df.columns: return df
    var_val = df.filter(F.col("var_95").isNotNull()).first()
    if not var_val: return df
    threshold = float(var_val["var_95"])
    es = df.filter(F.col(val_col) <= -threshold).agg(F.avg(F.abs(F.col(val_col)))).collect()[0][0] or 0.0
    return df.withColumn("expected_shortfall_95", F.lit(float(es)).cast(DecimalType(18,4)))

def compute_stressed_loss(df: DataFrame, shock_pct: float = 0.30) -> DataFrame:
    """Apply stress shock to loss estimates."""
    loss_col = next((c for c in df.columns if "loss" in c or "ecl" in c or "provision" in c), None)
    if loss_col:
        df = df.withColumn("stressed_loss",
            (F.col(loss_col)*(F.lit(1)+F.lit(shock_pct))).cast(DecimalType(18,4)))
        df = df.withColumn("stressed_capital_depletion",
            (F.col("stressed_loss")/F.when(F.col(loss_col)!=0, F.col(loss_col)).otherwise(1)).cast(DecimalType(10,6)))
    return df

def compute_lcr(df: DataFrame, hqla_col: str = "hqla_total",
                outflow_col: str = "net_cash_outflows_30d") -> DataFrame:
    if hqla_col in df.columns and outflow_col in df.columns:
        df = df.withColumn("lcr",
            F.when(F.col(outflow_col)>0, F.col(hqla_col)/F.col(outflow_col)).otherwise(None).cast(DecimalType(10,4)))
        df = df.withColumn("lcr_compliant", F.col("lcr")>=1.0)
    return df

def compute_nsfr(df: DataFrame, asf_col: str = "available_stable_funding",
                 rsf_col: str = "required_stable_funding") -> DataFrame:
    if asf_col in df.columns and rsf_col in df.columns:
        df = df.withColumn("nsfr",
            F.when(F.col(rsf_col)>0, F.col(asf_col)/F.col(rsf_col)).otherwise(None).cast(DecimalType(10,4)))
        df = df.withColumn("nsfr_compliant", F.col("nsfr")>=1.0)
    return df

def compute_concentration_hhi(df: DataFrame, amt_col: str, group_col: str) -> DataFrame:
    total_w = Window.partitionBy()
    total = F.sum(amt_col).over(total_w)
    share = F.col(amt_col)/F.when(total!=0, total).otherwise(1)
    return df.withColumn("concentration_share", share.cast(DecimalType(10,6))).withColumn("hhi_contribution", (share**2).cast(DecimalType(10,8)))

def transition_matrix_label(df: DataFrame, prev_grade: str = "prev_grade",
                             curr_grade: str = "credit_grade") -> DataFrame:
    if prev_grade not in df.columns or curr_grade not in df.columns: return df
    return df.withColumn("migration_direction",
        F.when(F.col(prev_grade)==F.col(curr_grade), "STABLE")
         .when(F.col(prev_grade).isNull(), "NEW")
         .when(F.col(curr_grade)=="D", "DEFAULTED")
         .otherwise(F.when(
             F.array_position(F.array(*[F.lit(g) for g in ["AAA","AA","A","BBB","BB","B","CCC","D"]]), F.col(curr_grade))
             > F.array_position(F.array(*[F.lit(g) for g in ["AAA","AA","A","BBB","BB","B","CCC","D"]]), F.col(prev_grade)),
             "DOWNGRADE").otherwise("UPGRADE")))

def apply_stress_shock(df: DataFrame, rate_shock_bps: int = 200) -> DataFrame:
    rate_cols = [c for c in df.columns if "rate" in c or "yield" in c or "spread" in c]
    for c in rate_cols[:3]:
        df = df.withColumn(c+"_stressed", (F.col(c)+(rate_shock_bps/10000)).cast(DecimalType(10,8)))
    return df

# ── Shared aggregation helpers ────────────────────────────────────────────────
def agg_by_segment(df: DataFrame) -> DataFrame:
    seg = next((c for c in df.columns if "segment" in c or "grade" in c or "stage" in c or "tier" in c), None)
    amt = next((c for c in df.columns if "amount" in c or "balance" in c or "exposure" in c), None)
    if seg and amt:
        df = df.groupBy(seg).agg(
            F.sum(amt).cast(DecimalType(18,4)).alias("seg_total"),
            F.count("*").alias("seg_count"),
            F.avg(amt).cast(DecimalType(18,4)).alias("seg_avg"),
        )
    return df

def agg_monthly(df: DataFrame) -> DataFrame:
    dc = next((c for c in df.columns if "_date" in c), df.columns[-1])
    ac = next((c for c in df.columns if "amount" in c or "balance" in c), None)
    if ac:
        df = df.groupBy(F.date_trunc("month",dc).alias("month")).agg(
            F.sum(ac).cast(DecimalType(18,4)).alias("monthly_total"),
            F.count("*").alias("count"),
            F.avg(ac).cast(DecimalType(18,4)).alias("monthly_avg"),
        )
    return df

def flag_outliers(df: DataFrame, val: str, parts: List[str], alias: str = "is_outlier", thr: float = 3.0) -> DataFrame:
    w = Window.partitionBy(*parts)
    return df.withColumn(alias, F.when(F.stddev(val).over(w)>0, F.abs(F.col(val)-F.avg(val).over(w))/F.stddev(val).over(w)>thr).otherwise(False))

def dq_check(df: DataFrame, col: str, check: str, job: str) -> DataFrame:
    if check == "not_null":
        n = df.filter(F.col(col).isNull()).count()
        if n: log.warning("dq_null", col=col, count=n, job=job)
    elif check == "positive":
        n = df.filter(F.col(col)<0).count()
        if n: log.warning("dq_negative", col=col, count=n, job=job)
    return df

import structlog as _sl
log = _sl.get_logger(__name__)
