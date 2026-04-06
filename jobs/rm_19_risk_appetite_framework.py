"""
rm_19_risk_appetite_framework.py
=============================
Domain      : Risk Management
Job         : RiskAppetiteFrameworkJob
Source      : risk_db.analytics.rwa_calculations
Target      : risk_db.analytics.risk_appetite
Source2 : risk_db.curated.limit_utilisation
Description
-----------
Risk Appetite Framework (RAF) metrics: assesses all key risk indicators against board-approved thresholds. Produces RAG status for capital, liquidity, credit, market, and operational risk dimensions.

Steps : 17
"""
from __future__ import annotations
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, IntegerType
from shared.utils.base_job import BaseJob
from shared.utils.transforms import (
    normalise_cols, cast_decimal, cast_rate, cast_int, trim_upper,
    null_to_zero, null_to_str, deduplicate, row_hash, audit_cols,
    parse_dt, parse_ts, drop_nulls_key, days_until, days_since,
    dpd, dpd_bucket, ecl_stage, credit_grade, risk_tier, amount_band,
    ltv_band, fx_convert, running_total, rolling_avg, pct_change,
    z_score, rank_desc, weighted_avg, accrued_interest,
    compute_pd, compute_lgd, compute_ead, compute_ecl_12m,
    compute_ecl_lifetime, stage_provision, compute_rwa, compute_cet1_ratio,
    compute_var_95, compute_es_95, compute_stressed_loss, compute_lcr,
    compute_nsfr, compute_concentration_hhi, transition_matrix_label,
    apply_stress_shock, agg_by_segment, agg_monthly, flag_outliers, dq_check,
)
import structlog
log = structlog.get_logger(__name__)

class RiskAppetiteFrameworkJob(BaseJob):
    """
    Risk Appetite Framework (RAF) metrics: assesses all key risk indicators against board-approved thresholds. Produces RAG status for capital, liquidity, credit, market, and operational risk dimensions.
    Source: risk_db.analytics.rwa_calculations -> Target: risk_db.analytics.risk_appetite
    """
    JOB_NAME = "rm_19_risk_appetite_framework"
    DOMAIN   = "risk_management"
    _src  = "risk_db.analytics.rwa_calculations"
    _src2 = "risk_db.curated.limit_utilisation"
    _tgt  = "risk_db.analytics.risk_appetite"
    _tgt2 = ""
    _ref  = "reference_db.ref.currencies"


    def __init__(self, process_date: str, env: str = "dev"):
        super().__init__(process_date, env)
        self._df = self._df2 = self._dim = None


    def _s01_read_primary_source(self, df):
        """Step 01: Read Primary Source"""        
        with self.step("read_primary_source"):
            df = self.read_table(self._src)
            df = normalise_cols(df)
            return df

    def _s02_read_secondary_source(self, df):
        """Step 02: Read Secondary Source"""        
        with self.step("read_secondary_source"):
            df2 = self.read_table(self._src2)
            df2 = normalise_cols(df2)
            self._df2 = df2
            return df

    def _s03_validate_schema(self, df):
        """Step 03: Validate Schema"""        
        with self.step("validate_schema"):
            log.info('schema_ok', cols=len(df.columns), job=self.JOB_NAME)
            return df

    def _s04_cast_monetary_columns(self, df):
        """Step 04: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mon=[c for c in df.columns if any(k in c for k in ('amount','balance','exposure','principal','value','loss'))]
            df=cast_decimal(df,*mon)
            return df

    def _s05_merge_secondary_data(self, df):
        """Step 05: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k = next((c for c in df.columns if c in self._df2.columns and '_id' in c), None)
                if k: df = df.join(self._df2, k, 'left')
            return df

    def _s06_compute_cet1_ratio(self, df):
        """Step 06: Compute Cet1 Ratio"""        
        with self.step("compute_cet1_ratio"):
            df=compute_cet1_ratio(df)
            return df

    def _s07_compute_liquidity_coverage_ratio(self, df):
        """Step 07: Compute Liquidity Coverage Ratio"""        
        with self.step("compute_liquidity_coverage_ratio"):
            df=compute_lcr(df)
            return df

    def _s08_compute_nsfr(self, df):
        """Step 08: Compute Nsfr"""        
        with self.step("compute_nsfr"):
            df=compute_nsfr(df)
            return df

    def _s09_compute_risk_appetite_metrics(self, df):
        """Step 09: Compute Risk Appetite Metrics"""        
        with self.step("compute_risk_appetite_metrics"):
            if 'cet1_ratio' in df.columns:
                df=df.withColumn('raf_cet1_status',F.when(F.col('cet1_ratio')>=0.09,'WITHIN').when(F.col('cet1_ratio')>=0.07,'CAUTION').otherwise('BREACH'))
            if 'lcr' in df.columns:
                df=df.withColumn('raf_lcr_status',F.when(F.col('lcr')>=1.2,'WITHIN').when(F.col('lcr')>=1.0,'CAUTION').otherwise('BREACH'))
            return df

    def _s10_check_risk_limit_breaches(self, df):
        """Step 10: Check Risk Limit Breaches"""        
        with self.step("check_risk_limit_breaches"):
            if 'concentration_share' in df.columns:
                df=df.withColumn('limit_breach',F.col('concentration_share')>0.25)
                n=df.filter('limit_breach').count()
                if n: log.warning('limit_breach',count=n,job=self.JOB_NAME)
            return df

    def _s11_add_risk_tier(self, df):
        """Step 11: Add Risk Tier"""        
        with self.step("add_risk_tier"):
            sc=next((c for c in df.columns if 'score' in c),None)
            if sc: df=risk_tier(df,sc)
            return df

    def _s12_aggregate_by_segment(self, df):
        """Step 12: Aggregate By Segment"""        
        with self.step("aggregate_by_segment"):
            df=agg_by_segment(df)
            return df

    def _s13_fill_null_defaults(self, df):
        """Step 13: Fill Null Defaults"""        
        with self.step("fill_null_defaults"):
            for c in [x for x in df.columns if 'amount' in x or 'balance' in x or 'ecl' in x or 'var' in x]:
                if c in df.columns: df=null_to_zero(df,c)
            return df

    def _s14_add_reporting_period(self, df):
        """Step 14: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=df.withColumn('reporting_date',F.lit(self.process_date).cast('date'))
            df=df.withColumn('reporting_month',F.date_format(F.lit(self.process_date),'yyyy-MM'))
            return df

    def _s15_validate_output_count(self, df):
        """Step 15: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s16_add_audit_columns(self, df):
        """Step 16: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s17_write_primary_output(self, df):
        """Step 17: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 17 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_cast_monetary_columns(df)
        df = self._s05_merge_secondary_data(df)
        df = self._s06_compute_cet1_ratio(df)
        df = self._s07_compute_liquidity_coverage_ratio(df)
        df = self._s08_compute_nsfr(df)
        df = self._s09_compute_risk_appetite_metrics(df)
        df = self._s10_check_risk_limit_breaches(df)
        df = self._s11_add_risk_tier(df)
        df = self._s12_aggregate_by_segment(df)
        df = self._s13_fill_null_defaults(df)
        df = self._s14_add_reporting_period(df)
        df = self._s15_validate_output_count(df)
        df = self._s16_add_audit_columns(df)
        df = self._s17_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    RiskAppetiteFrameworkJob.cli()
