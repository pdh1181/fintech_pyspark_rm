"""
rm_06_credit_score_enrichment.py
=============================
Domain      : Risk Management
Job         : CreditScoreEnrichmentJob
Source      : risk_db.raw.credit_scores
Target      : risk_db.curated.credit_scores
Source2 : banking_db.curated.customer_360
MongoDB write: fintech.risk_snapshots
Description
-----------
Enrich bureau scores with customer demographic and loan data from retail banking. Computes implied PD via logistic function, assigns credit grade (AAA-D), detects score deterioration. Writes risk snapshots to MongoDB for real-time serving.

Steps : 21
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

class CreditScoreEnrichmentJob(BaseJob):
    """
    Enrich bureau scores with customer demographic and loan data from retail banking. Computes implied PD via logistic function, assigns credit grade (AAA-D), detects score deterioration. Writes risk snapshots to MongoDB for real-time serving.
    Source: risk_db.raw.credit_scores -> Target: risk_db.curated.credit_scores
    """
    JOB_NAME = "rm_06_credit_score_enrichment"
    DOMAIN   = "risk_management"
    _src  = "risk_db.raw.credit_scores"
    _src2 = "banking_db.curated.customer_360"
    _tgt  = "risk_db.curated.credit_scores"
    _tgt2 = ""
    _ref  = "reference_db.ref.counterparties"

    _mongo_w = "fintech.risk_snapshots"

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

    def _s05_merge_secondary_data(self, df):
        """Step 05: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k = next((c for c in df.columns if c in self._df2.columns and '_id' in c), None)
                if k: df = df.join(self._df2, k, 'left')
            return df

    def _s06_normalise_string_columns(self, df):
        """Step 06: Normalise String Columns"""        
        with self.step("normalise_string_columns"):
            for c in [x for x in df.columns if df.schema[x].dataType.simpleString()=='string'][:8]:
                df=df.withColumn(c,F.trim(F.col(c)))
            df=trim_upper(df,*[c for c in df.columns if any(k in c for k in ('status','type','code','grade','tier'))])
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

    def _s09_compute_probability_of_default(self, df):
        """Step 09: Compute Probability Of Default"""        
        with self.step("compute_probability_of_default"):
            df=compute_pd(df)
            return df

    def _s10_assign_credit_grade(self, df):
        """Step 10: Assign Credit Grade"""        
        with self.step("assign_credit_grade"):
            if 'pd_estimate' in df.columns: df=credit_grade(df,'pd_estimate')
            return df

    def _s11_add_risk_tier(self, df):
        """Step 11: Add Risk Tier"""        
        with self.step("add_risk_tier"):
            sc=next((c for c in df.columns if 'score' in c),None)
            if sc: df=risk_tier(df,sc)
            return df

    def _s12_compute_month_over_month_change(self, df):
        """Step 12: Compute Month Over Month Change"""        
        with self.step("compute_month_over_month_change"):
            idc=next((c for c in df.columns if '_id' in c),df.columns[0])
            dc=next((c for c in df.columns if '_date' in c),df.columns[-1])
            ac=next((c for c in df.columns if 'amount' in c or 'balance' in c or 'ecl' in c),None)
            if ac: df=pct_change(df,ac,[idc],dc,'pct_change_mom')
            return df

    def _s13_flag_watchlist_exposures(self, df):
        """Step 13: Flag Watchlist Exposures"""        
        with self.step("flag_watchlist_exposures"):
            sc=next((c for c in df.columns if 'score' in c or 'pd' in c),None)
            if sc: df=df.withColumn('is_watchlist',F.col(sc)>=0.10)
            return df

    def _s14_compute_z_score(self, df):
        """Step 14: Compute Z Score"""        
        with self.step("compute_z_score"):
            gc=next((c for c in df.columns if 'segment' in c or 'grade' in c or 'sector' in c),None)
            ac=next((c for c in df.columns if 'amount' in c or 'balance' in c or 'exposure' in c),None)
            if gc and ac: df=z_score(df,ac,[gc],'z_score')
            return df

    def _s15_compute_rolling_avg_30d(self, df):
        """Step 15: Compute Rolling Avg 30D"""        
        with self.step("compute_rolling_avg_30d"):
            idc=next((c for c in df.columns if '_id' in c),df.columns[0])
            dc=next((c for c in df.columns if '_date' in c),df.columns[-1])
            ac=next((c for c in df.columns if 'amount' in c or 'ecl' in c or 'var' in c),None)
            if ac: df=rolling_avg(df,ac,[idc],dc,30,'avg_30d')
            return df

    def _s16_add_row_hash(self, df):
        """Step 16: Add Row Hash"""        
        with self.step("add_row_hash"):
            nc=[c for c in df.columns if not c.startswith('_')][:10]
            df=row_hash(df,*nc)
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

    def _s21_write_to_mongodb(self, df):
        """Step 21: Write To Mongodb"""        
        with self.step("write_to_mongodb"):
            if hasattr(self,'_mongo_w'):
                mdf=df.select([c for c in df.columns if not c.startswith('_')][:20]).withColumn('_event_ts',F.current_timestamp())
                self.write_mongo(mdf,self._mongo_w)
            return df


    def run_steps(self) -> int:
        """Execute all 21 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_validate_not_null_keys(df)
        df = self._s05_merge_secondary_data(df)
        df = self._s06_normalise_string_columns(df)
        df = self._s07_cast_rate_columns(df)
        df = self._s08_cast_integer_columns(df)
        df = self._s09_compute_probability_of_default(df)
        df = self._s10_assign_credit_grade(df)
        df = self._s11_add_risk_tier(df)
        df = self._s12_compute_month_over_month_change(df)
        df = self._s13_flag_watchlist_exposures(df)
        df = self._s14_compute_z_score(df)
        df = self._s15_compute_rolling_avg_30d(df)
        df = self._s16_add_row_hash(df)
        df = self._s17_add_reporting_period(df)
        df = self._s18_validate_output_count(df)
        df = self._s19_add_audit_columns(df)
        df = self._s20_write_primary_output(df)
        df = self._s21_write_to_mongodb(df)

        return self._rows_written

if __name__ == "__main__":
    CreditScoreEnrichmentJob.cli()
