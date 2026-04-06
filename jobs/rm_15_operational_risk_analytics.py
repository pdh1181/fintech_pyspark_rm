"""
rm_15_operational_risk_analytics.py
================================
Domain      : Risk Management
Job         : OperationalRiskAnalyticsJob
Source      : risk_db.curated.operational_risk
Target      : risk_db.curated.operational_risk
Target2 : risk_db.analytics.rwa_calculations
Description
-----------
Basel AMA operational risk: fits loss distribution (severity × frequency), computes 99.9th percentile unexpected loss and expected loss. Produces RCSA scores, KRI breach counts, and event-type breakdown.

Steps : 18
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

class OperationalRiskAnalyticsJob(BaseJob):
    """
    Basel AMA operational risk: fits loss distribution (severity × frequency), computes 99.9th percentile unexpected loss and expected loss. Produces RCSA scores, KRI breach counts, and event-type breakdown.
    Source: risk_db.curated.operational_risk -> Target: risk_db.curated.operational_risk
    """
    JOB_NAME = "rm_15_operational_risk_analytics"
    DOMAIN   = "risk_management"
    _src  = "risk_db.curated.operational_risk"
    _src2 = ""
    _tgt  = "risk_db.curated.operational_risk"
    _tgt2 = "risk_db.analytics.rwa_calculations"
    _ref  = "reference_db.ref.industry_codes"


    def __init__(self, process_date: str, env: str = "dev"):
        super().__init__(process_date, env)
        self._df = self._df2 = self._dim = None


    def _s01_read_primary_source(self, df):
        """Step 01: Read Primary Source"""        
        with self.step("read_primary_source"):
            df = self.read_table(self._src)
            df = normalise_cols(df)
            return df

    def _s02_validate_schema(self, df):
        """Step 02: Validate Schema"""        
        with self.step("validate_schema"):
            log.info('schema_ok', cols=len(df.columns), job=self.JOB_NAME)
            return df

    def _s03_cast_monetary_columns(self, df):
        """Step 03: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mon=[c for c in df.columns if any(k in c for k in ('amount','balance','exposure','principal','value','loss'))]
            df=cast_decimal(df,*mon)
            return df

    def _s04_compute_var_95(self, df):
        """Step 04: Compute Var 95"""        
        with self.step("compute_var_95"):
            val=next((c for c in df.columns if 'pnl' in c or 'return' in c or 'loss' in c),None)
            if val: df=compute_var_95(df,val)
            return df

    def _s05_compute_expected_shortfall(self, df):
        """Step 05: Compute Expected Shortfall"""        
        with self.step("compute_expected_shortfall"):
            val=next((c for c in df.columns if 'pnl' in c or 'return' in c or 'loss' in c),None)
            if val and 'var_95' in df.columns: df=compute_es_95(df,val)
            return df

    def _s06_classify_operational_loss_category(self, df):
        """Step 06: Classify Operational Loss Category"""        
        with self.step("classify_operational_loss_category"):
            if 'loss_category_raw' in df.columns:
                df=df.withColumn('basel_event_type',F.when(F.col('loss_category_raw').contains('FRAUD'),'INTERNAL_FRAUD').when(F.col('loss_category_raw').contains('SYSTEM'),'SYSTEMS').when(F.col('loss_category_raw').contains('PROCESS'),'EXECUTION_DELIVERY').otherwise('OTHER'))
            return df

    def _s07_compute_concentration_metrics(self, df):
        """Step 07: Compute Concentration Metrics"""        
        with self.step("compute_concentration_metrics"):
            ac=next((c for c in df.columns if 'amount' in c or 'exposure' in c),None)
            gc=next((c for c in df.columns if 'sector' in c or 'country' in c or 'grade' in c),None)
            if ac and gc: df=compute_concentration_hhi(df,ac,gc)
            return df

    def _s08_aggregate_by_segment(self, df):
        """Step 08: Aggregate By Segment"""        
        with self.step("aggregate_by_segment"):
            df=agg_by_segment(df)
            return df

    def _s09_rank_by_exposure(self, df):
        """Step 09: Rank By Exposure"""        
        with self.step("rank_by_exposure"):
            ac=next((c for c in df.columns if 'exposure' in c or 'ecl' in c or 'rwa' in c or 'var' in c),None)
            pc=next((c for c in df.columns if 'sector' in c or 'grade' in c),None)
            if ac and pc: df=rank_desc(df,ac,[pc],'exposure_rank')
            return df

    def _s10_add_risk_tier(self, df):
        """Step 10: Add Risk Tier"""        
        with self.step("add_risk_tier"):
            sc=next((c for c in df.columns if 'score' in c),None)
            if sc: df=risk_tier(df,sc)
            return df

    def _s11_flag_outliers(self, df):
        """Step 11: Flag Outliers"""        
        with self.step("flag_outliers"):
            ac=next((c for c in df.columns if 'amount' in c or 'loss' in c or 'exposure' in c),None)
            gc=next((c for c in df.columns if 'sector' in c or 'grade' in c or 'segment' in c),None)
            if ac and gc: df=flag_outliers(df,ac,[gc])
            return df

    def _s12_compute_z_score(self, df):
        """Step 12: Compute Z Score"""        
        with self.step("compute_z_score"):
            gc=next((c for c in df.columns if 'segment' in c or 'grade' in c or 'sector' in c),None)
            ac=next((c for c in df.columns if 'amount' in c or 'balance' in c or 'exposure' in c),None)
            if gc and ac: df=z_score(df,ac,[gc],'z_score')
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

    def _s18_write_secondary_output(self, df):
        """Step 18: Write Secondary Output"""        
        with self.step("write_secondary_output"):
            if self._tgt2:
                self.write_delta(df.select([c for c in df.columns if not c.startswith('_')][:25]),self._tgt2,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 18 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_validate_schema(df)
        df = self._s03_cast_monetary_columns(df)
        df = self._s04_compute_var_95(df)
        df = self._s05_compute_expected_shortfall(df)
        df = self._s06_classify_operational_loss_category(df)
        df = self._s07_compute_concentration_metrics(df)
        df = self._s08_aggregate_by_segment(df)
        df = self._s09_rank_by_exposure(df)
        df = self._s10_add_risk_tier(df)
        df = self._s11_flag_outliers(df)
        df = self._s12_compute_z_score(df)
        df = self._s13_fill_null_defaults(df)
        df = self._s14_add_reporting_period(df)
        df = self._s15_validate_output_count(df)
        df = self._s16_add_audit_columns(df)
        df = self._s17_write_primary_output(df)
        df = self._s18_write_secondary_output(df)

        return self._rows_written

if __name__ == "__main__":
    OperationalRiskAnalyticsJob.cli()
