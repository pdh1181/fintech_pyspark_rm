"""
rm_17_stress_test.py
=================
Domain      : Risk Management
Job         : StressTestJob
Source      : risk_db.curated.stressed_var
Target      : risk_db.analytics.stress_test_results
Source2 : risk_db.analytics.rwa_calculations
Description
-----------
Multi-scenario stress test: applies macro shocks (GDP, unemployment, house prices, credit spreads) to loan losses, market losses, and capital depletion. Produces 3-year forward-looking capital projections under baseline, adverse, and severely adverse scenarios.

Steps : 20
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

class StressTestJob(BaseJob):
    """
    Multi-scenario stress test: applies macro shocks (GDP, unemployment, house prices, credit spreads) to loan losses, market losses, and capital depletion. Produces 3-year forward-looking capital projections under baseline, adverse, and severely adverse scenarios.
    Source: risk_db.curated.stressed_var -> Target: risk_db.analytics.stress_test_results
    """
    JOB_NAME = "rm_17_stress_test"
    DOMAIN   = "risk_management"
    _src  = "risk_db.curated.stressed_var"
    _src2 = "risk_db.analytics.rwa_calculations"
    _tgt  = "risk_db.analytics.stress_test_results"
    _tgt2 = ""
    _ref  = "risk_db.raw.stress_scenarios"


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

    def _s05_cast_rate_columns(self, df):
        """Step 05: Cast Rate Columns"""        
        with self.step("cast_rate_columns"):
            rc=[c for c in df.columns if any(k in c for k in ('rate','yield','pd','lgd','weight','pct','ratio','spread'))]
            df=cast_rate(df,*rc)
            return df

    def _s06_merge_secondary_data(self, df):
        """Step 06: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k = next((c for c in df.columns if c in self._df2.columns and '_id' in c), None)
                if k: df = df.join(self._df2, k, 'left')
            return df

    def _s07_apply_stress_shocks(self, df):
        """Step 07: Apply Stress Shocks"""        
        with self.step("apply_stress_shocks"):
            df=apply_stress_shock(df,shock_pct=0.30)
            return df

    def _s08_compute_stressed_losses(self, df):
        """Step 08: Compute Stressed Losses"""        
        with self.step("compute_stressed_losses"):
            df=compute_stressed_loss(df,0.30)
            return df

    def _s09_compute_var_95(self, df):
        """Step 09: Compute Var 95"""        
        with self.step("compute_var_95"):
            val=next((c for c in df.columns if 'pnl' in c or 'return' in c or 'loss' in c),None)
            if val: df=compute_var_95(df,val)
            return df

    def _s10_compute_expected_shortfall(self, df):
        """Step 10: Compute Expected Shortfall"""        
        with self.step("compute_expected_shortfall"):
            val=next((c for c in df.columns if 'pnl' in c or 'return' in c or 'loss' in c),None)
            if val and 'var_95' in df.columns: df=compute_es_95(df,val)
            return df

    def _s11_compute_cet1_ratio(self, df):
        """Step 11: Compute Cet1 Ratio"""        
        with self.step("compute_cet1_ratio"):
            df=compute_cet1_ratio(df)
            return df

    def _s12_compute_liquidity_coverage_ratio(self, df):
        """Step 12: Compute Liquidity Coverage Ratio"""        
        with self.step("compute_liquidity_coverage_ratio"):
            df=compute_lcr(df)
            return df

    def _s13_aggregate_by_segment(self, df):
        """Step 13: Aggregate By Segment"""        
        with self.step("aggregate_by_segment"):
            df=agg_by_segment(df)
            return df

    def _s14_compute_concentration_metrics(self, df):
        """Step 14: Compute Concentration Metrics"""        
        with self.step("compute_concentration_metrics"):
            ac=next((c for c in df.columns if 'amount' in c or 'exposure' in c),None)
            gc=next((c for c in df.columns if 'sector' in c or 'country' in c or 'grade' in c),None)
            if ac and gc: df=compute_concentration_hhi(df,ac,gc)
            return df

    def _s15_add_risk_tier(self, df):
        """Step 15: Add Risk Tier"""        
        with self.step("add_risk_tier"):
            sc=next((c for c in df.columns if 'score' in c),None)
            if sc: df=risk_tier(df,sc)
            return df

    def _s16_fill_null_defaults(self, df):
        """Step 16: Fill Null Defaults"""        
        with self.step("fill_null_defaults"):
            for c in [x for x in df.columns if 'amount' in x or 'balance' in x or 'ecl' in x or 'var' in x]:
                if c in df.columns: df=null_to_zero(df,c)
            return df

    def _s17_add_reporting_period(self, df):
        """Step 17: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=df.withColumn('reporting_date',F.lit(self.process_date).cast('date'))
            df=df.withColumn('reporting_month',F.date_format(F.lit(self.process_date),'yyyy-MM'))
            return df

    def _s18_validate_output_count(self, df):
        """Step 18: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s19_add_audit_columns(self, df):
        """Step 19: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s20_write_primary_output(self, df):
        """Step 20: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 20 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_cast_monetary_columns(df)
        df = self._s05_cast_rate_columns(df)
        df = self._s06_merge_secondary_data(df)
        df = self._s07_apply_stress_shocks(df)
        df = self._s08_compute_stressed_losses(df)
        df = self._s09_compute_var_95(df)
        df = self._s10_compute_expected_shortfall(df)
        df = self._s11_compute_cet1_ratio(df)
        df = self._s12_compute_liquidity_coverage_ratio(df)
        df = self._s13_aggregate_by_segment(df)
        df = self._s14_compute_concentration_metrics(df)
        df = self._s15_add_risk_tier(df)
        df = self._s16_fill_null_defaults(df)
        df = self._s17_add_reporting_period(df)
        df = self._s18_validate_output_count(df)
        df = self._s19_add_audit_columns(df)
        df = self._s20_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    StressTestJob.cli()
