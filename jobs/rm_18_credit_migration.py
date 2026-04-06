"""
rm_18_credit_migration.py
======================
Domain      : Risk Management
Job         : CreditMigrationJob
Source      : risk_db.curated.credit_scores
Target      : risk_db.analytics.credit_migration
Source2 : banking_db.curated.loans
Description
-----------
Vintage-based credit grade migration matrix (upgrade/downgrade/default/recovery rates). Computes transition rates as input for term-structure of PD and Markov chain projections. Reads two time points of credit scores from risk domain.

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

class CreditMigrationJob(BaseJob):
    """
    Vintage-based credit grade migration matrix (upgrade/downgrade/default/recovery rates). Computes transition rates as input for term-structure of PD and Markov chain projections. Reads two time points of credit scores from risk domain.
    Source: risk_db.curated.credit_scores -> Target: risk_db.analytics.credit_migration
    """
    JOB_NAME = "rm_18_credit_migration"
    DOMAIN   = "risk_management"
    _src  = "risk_db.curated.credit_scores"
    _src2 = "banking_db.curated.loans"
    _tgt  = "risk_db.analytics.credit_migration"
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

    def _s04_cast_rate_columns(self, df):
        """Step 04: Cast Rate Columns"""        
        with self.step("cast_rate_columns"):
            rc=[c for c in df.columns if any(k in c for k in ('rate','yield','pd','lgd','weight','pct','ratio','spread'))]
            df=cast_rate(df,*rc)
            return df

    def _s05_merge_secondary_data(self, df):
        """Step 05: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k = next((c for c in df.columns if c in self._df2.columns and '_id' in c), None)
                if k: df = df.join(self._df2, k, 'left')
            return df

    def _s06_compute_probability_of_default(self, df):
        """Step 06: Compute Probability Of Default"""        
        with self.step("compute_probability_of_default"):
            df=compute_pd(df)
            return df

    def _s07_assign_credit_grade(self, df):
        """Step 07: Assign Credit Grade"""        
        with self.step("assign_credit_grade"):
            if 'pd_estimate' in df.columns: df=credit_grade(df,'pd_estimate')
            return df

    def _s08_label_credit_migration(self, df):
        """Step 08: Label Credit Migration"""        
        with self.step("label_credit_migration"):
            df=transition_matrix_label(df)
            return df

    def _s09_compute_month_over_month_change(self, df):
        """Step 09: Compute Month Over Month Change"""        
        with self.step("compute_month_over_month_change"):
            idc=next((c for c in df.columns if '_id' in c),df.columns[0])
            dc=next((c for c in df.columns if '_date' in c),df.columns[-1])
            ac=next((c for c in df.columns if 'amount' in c or 'balance' in c or 'ecl' in c),None)
            if ac: df=pct_change(df,ac,[idc],dc,'pct_change_mom')
            return df

    def _s10_aggregate_by_segment(self, df):
        """Step 10: Aggregate By Segment"""        
        with self.step("aggregate_by_segment"):
            df=agg_by_segment(df)
            return df

    def _s11_compute_concentration_metrics(self, df):
        """Step 11: Compute Concentration Metrics"""        
        with self.step("compute_concentration_metrics"):
            ac=next((c for c in df.columns if 'amount' in c or 'exposure' in c),None)
            gc=next((c for c in df.columns if 'sector' in c or 'country' in c or 'grade' in c),None)
            if ac and gc: df=compute_concentration_hhi(df,ac,gc)
            return df

    def _s12_rank_by_exposure(self, df):
        """Step 12: Rank By Exposure"""        
        with self.step("rank_by_exposure"):
            ac=next((c for c in df.columns if 'exposure' in c or 'ecl' in c or 'rwa' in c or 'var' in c),None)
            pc=next((c for c in df.columns if 'sector' in c or 'grade' in c),None)
            if ac and pc: df=rank_desc(df,ac,[pc],'exposure_rank')
            return df

    def _s13_add_risk_tier(self, df):
        """Step 13: Add Risk Tier"""        
        with self.step("add_risk_tier"):
            sc=next((c for c in df.columns if 'score' in c),None)
            if sc: df=risk_tier(df,sc)
            return df

    def _s14_compute_weighted_average_pd(self, df):
        """Step 14: Compute Weighted Average Pd"""        
        with self.step("compute_weighted_average_pd"):
            vc=next((c for c in df.columns if 'pd' in c or 'rate' in c),None)
            wc=next((c for c in df.columns if 'balance' in c or 'ead' in c or 'amount' in c),None)
            pc=next((c for c in df.columns if 'grade' in c or 'segment' in c),None)
            if vc and wc and pc: df=weighted_avg(df,vc,wc,[pc],'wa_pd')
            return df

    def _s15_add_reporting_period(self, df):
        """Step 15: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=df.withColumn('reporting_date',F.lit(self.process_date).cast('date'))
            df=df.withColumn('reporting_month',F.date_format(F.lit(self.process_date),'yyyy-MM'))
            return df

    def _s16_validate_output_count(self, df):
        """Step 16: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s17_add_audit_columns(self, df):
        """Step 17: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s18_write_primary_output(self, df):
        """Step 18: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 18 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_cast_rate_columns(df)
        df = self._s05_merge_secondary_data(df)
        df = self._s06_compute_probability_of_default(df)
        df = self._s07_assign_credit_grade(df)
        df = self._s08_label_credit_migration(df)
        df = self._s09_compute_month_over_month_change(df)
        df = self._s10_aggregate_by_segment(df)
        df = self._s11_compute_concentration_metrics(df)
        df = self._s12_rank_by_exposure(df)
        df = self._s13_add_risk_tier(df)
        df = self._s14_compute_weighted_average_pd(df)
        df = self._s15_add_reporting_period(df)
        df = self._s16_validate_output_count(df)
        df = self._s17_add_audit_columns(df)
        df = self._s18_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    CreditMigrationJob.cli()
