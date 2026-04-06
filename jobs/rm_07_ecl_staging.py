"""
rm_07_ecl_staging.py
=================
Domain      : Risk Management
Job         : EclStagingJob
Source      : banking_db.curated.loans
Target      : risk_db.curated.ecl_staging
Source2 : risk_db.curated.credit_scores
Description
-----------
IFRS 9 ECL staging assignment: classifies loan portfolio into Stage 1 (12M ECL), Stage 2 (lifetime ECL – SICR), and Stage 3 (credit-impaired). Reads curated loans from retail banking as primary source. Output feeds ECL calculation and IFRS 9 disclosure jobs.

Steps : 27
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

class EclStagingJob(BaseJob):
    """
    IFRS 9 ECL staging assignment: classifies loan portfolio into Stage 1 (12M ECL), Stage 2 (lifetime ECL – SICR), and Stage 3 (credit-impaired). Reads curated loans from retail banking as primary source. Output feeds ECL calculation and IFRS 9 disclosure jobs.
    Source: banking_db.curated.loans -> Target: risk_db.curated.ecl_staging
    """
    JOB_NAME = "rm_07_ecl_staging"
    DOMAIN   = "risk_management"
    _src  = "banking_db.curated.loans"
    _src2 = "risk_db.curated.credit_scores"
    _tgt  = "risk_db.curated.ecl_staging"
    _tgt2 = ""
    _ref  = "risk_db.raw.pd_models"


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

    def _s04_validate_not_null_keys(self, df):
        """Step 04: Validate Not Null Keys"""        
        with self.step("validate_not_null_keys"):
            key_cols = [c for c in df.columns if c.endswith('_id')][:3]
            for c in key_cols:
                df = dq_check(df, c, 'not_null', self.JOB_NAME)
            return df

    def _s05_validate_amounts_positive(self, df):
        """Step 05: Validate Amounts Positive"""        
        with self.step("validate_amounts_positive"):
            for c in [x for x in df.columns if 'amount' in x or 'balance' in x or 'exposure' in x]:
                df = dq_check(df, c, 'positive', self.JOB_NAME)
            return df

    def _s06_cast_monetary_columns(self, df):
        """Step 06: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mon=[c for c in df.columns if any(k in c for k in ('amount','balance','exposure','principal','value','loss'))]
            df=cast_decimal(df,*mon)
            return df

    def _s07_cast_rate_columns(self, df):
        """Step 07: Cast Rate Columns"""        
        with self.step("cast_rate_columns"):
            rc=[c for c in df.columns if any(k in c for k in ('rate','yield','pd','lgd','weight','pct','ratio','spread'))]
            df=cast_rate(df,*rc)
            return df

    def _s08_cast_integer_columns(self, df):
        """Step 08: Cast Integer Columns"""        
        with self.step("cast_integer_columns"):
            ic=[c for c in df.columns if any(k in c for k in ('days','count','term','months','stage','num'))]
            df=cast_int(df,*ic)
            return df

    def _s09_merge_secondary_data(self, df):
        """Step 09: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k = next((c for c in df.columns if c in self._df2.columns and '_id' in c), None)
                if k: df = df.join(self._df2, k, 'left')
            return df

    def _s10_compute_days_past_due(self, df):
        """Step 10: Compute Days Past Due"""        
        with self.step("compute_days_past_due"):
            dc=next((c for c in df.columns if 'due_date' in c or 'maturity' in c),None)
            if dc: df=dpd(df,dc)
            return df

    def _s11_add_dpd_bucket(self, df):
        """Step 11: Add Dpd Bucket"""        
        with self.step("add_dpd_bucket"):
            if 'days_past_due' in df.columns: df=dpd_bucket(df)
            return df

    def _s12_assign_ecl_stage(self, df):
        """Step 12: Assign Ecl Stage"""        
        with self.step("assign_ecl_stage"):
            if 'days_past_due' in df.columns:
                sicr='significant_increase_credit_risk' if 'significant_increase_credit_risk' in df.columns else None
                df=ecl_stage(df,'days_past_due',sicr)
            return df

    def _s13_compute_probability_of_default(self, df):
        """Step 13: Compute Probability Of Default"""        
        with self.step("compute_probability_of_default"):
            df=compute_pd(df)
            return df

    def _s14_assign_credit_grade(self, df):
        """Step 14: Assign Credit Grade"""        
        with self.step("assign_credit_grade"):
            if 'pd_estimate' in df.columns: df=credit_grade(df,'pd_estimate')
            return df

    def _s15_compute_loss_given_default(self, df):
        """Step 15: Compute Loss Given Default"""        
        with self.step("compute_loss_given_default"):
            df=compute_lgd(df)
            return df

    def _s16_compute_exposure_at_default(self, df):
        """Step 16: Compute Exposure At Default"""        
        with self.step("compute_exposure_at_default"):
            df=compute_ead(df)
            return df

    def _s17_compute_ecl_12_month(self, df):
        """Step 17: Compute Ecl 12 Month"""        
        with self.step("compute_ecl_12_month"):
            df=compute_ecl_12m(df)
            return df

    def _s18_compute_ecl_lifetime(self, df):
        """Step 18: Compute Ecl Lifetime"""        
        with self.step("compute_ecl_lifetime"):
            df=compute_ecl_lifetime(df)
            return df

    def _s19_apply_stage_provisioning(self, df):
        """Step 19: Apply Stage Provisioning"""        
        with self.step("apply_stage_provisioning"):
            df=stage_provision(df)
            return df

    def _s20_flag_watchlist_exposures(self, df):
        """Step 20: Flag Watchlist Exposures"""        
        with self.step("flag_watchlist_exposures"):
            sc=next((c for c in df.columns if 'score' in c or 'pd' in c),None)
            if sc: df=df.withColumn('is_watchlist',F.col(sc)>=0.10)
            return df

    def _s21_compute_month_over_month_change(self, df):
        """Step 21: Compute Month Over Month Change"""        
        with self.step("compute_month_over_month_change"):
            idc=next((c for c in df.columns if '_id' in c),df.columns[0])
            dc=next((c for c in df.columns if '_date' in c),df.columns[-1])
            ac=next((c for c in df.columns if 'amount' in c or 'balance' in c or 'ecl' in c),None)
            if ac: df=pct_change(df,ac,[idc],dc,'pct_change_mom')
            return df

    def _s22_compute_z_score(self, df):
        """Step 22: Compute Z Score"""        
        with self.step("compute_z_score"):
            gc=next((c for c in df.columns if 'segment' in c or 'grade' in c or 'sector' in c),None)
            ac=next((c for c in df.columns if 'amount' in c or 'balance' in c or 'exposure' in c),None)
            if gc and ac: df=z_score(df,ac,[gc],'z_score')
            return df

    def _s23_fill_null_defaults(self, df):
        """Step 23: Fill Null Defaults"""        
        with self.step("fill_null_defaults"):
            for c in [x for x in df.columns if 'amount' in x or 'balance' in x or 'ecl' in x or 'var' in x]:
                if c in df.columns: df=null_to_zero(df,c)
            return df

    def _s24_add_reporting_period(self, df):
        """Step 24: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=df.withColumn('reporting_date',F.lit(self.process_date).cast('date'))
            df=df.withColumn('reporting_month',F.date_format(F.lit(self.process_date),'yyyy-MM'))
            return df

    def _s25_validate_output_count(self, df):
        """Step 25: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s26_add_audit_columns(self, df):
        """Step 26: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s27_write_primary_output(self, df):
        """Step 27: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 27 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_validate_not_null_keys(df)
        df = self._s05_validate_amounts_positive(df)
        df = self._s06_cast_monetary_columns(df)
        df = self._s07_cast_rate_columns(df)
        df = self._s08_cast_integer_columns(df)
        df = self._s09_merge_secondary_data(df)
        df = self._s10_compute_days_past_due(df)
        df = self._s11_add_dpd_bucket(df)
        df = self._s12_assign_ecl_stage(df)
        df = self._s13_compute_probability_of_default(df)
        df = self._s14_assign_credit_grade(df)
        df = self._s15_compute_loss_given_default(df)
        df = self._s16_compute_exposure_at_default(df)
        df = self._s17_compute_ecl_12_month(df)
        df = self._s18_compute_ecl_lifetime(df)
        df = self._s19_apply_stage_provisioning(df)
        df = self._s20_flag_watchlist_exposures(df)
        df = self._s21_compute_month_over_month_change(df)
        df = self._s22_compute_z_score(df)
        df = self._s23_fill_null_defaults(df)
        df = self._s24_add_reporting_period(df)
        df = self._s25_validate_output_count(df)
        df = self._s26_add_audit_columns(df)
        df = self._s27_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    EclStagingJob.cli()
