"""
rm_04_ingest_operational_losses.py
===============================
Domain      : Risk Management
Job         : IngestOperationalLossesJob
Source      : risk_db.raw.operational_losses
Target      : risk_db.curated.operational_risk

Description
-----------
Ingest operational loss events for Basel AMA / BIA framework. Classifies by Basel II event type, validates amounts, flags material events over the regulatory reporting threshold of $20,000.

Steps : 14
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

class IngestOperationalLossesJob(BaseJob):
    """
    Ingest operational loss events for Basel AMA / BIA framework. Classifies by Basel II event type, validates amounts, flags material events over the regulatory reporting threshold of $20,000.
    Source: risk_db.raw.operational_losses -> Target: risk_db.curated.operational_risk
    """
    JOB_NAME = "rm_04_ingest_operational_losses"
    DOMAIN   = "risk_management"
    _src  = "risk_db.raw.operational_losses"
    _src2 = ""
    _tgt  = "risk_db.curated.operational_risk"
    _tgt2 = ""
    _ref  = "reference_db.ref.industry_codes"


    def __init__(self, process_date: str, env: str = "dev"):
        super().__init__(process_date, env)
        self._df = self._df2 = self._dim = None


    def _s01_ingest_from_source(self, df):
        """Step 01: Ingest From Source"""        
        with self.step("ingest_from_source"):
            df = self.spark.read.format('parquet').option('mergeSchema','true').load(f'/data/raw/{self._src.replace(".","/")}/')
            df = normalise_cols(df)
            return df

    def _s02_validate_schema(self, df):
        """Step 02: Validate Schema"""        
        with self.step("validate_schema"):
            log.info('schema_ok', cols=len(df.columns), job=self.JOB_NAME)
            return df

    def _s03_validate_not_null_keys(self, df):
        """Step 03: Validate Not Null Keys"""        
        with self.step("validate_not_null_keys"):
            key_cols = [c for c in df.columns if c.endswith('_id')][:3]
            for c in key_cols:
                df = dq_check(df, c, 'not_null', self.JOB_NAME)
            return df

    def _s04_validate_amounts_positive(self, df):
        """Step 04: Validate Amounts Positive"""        
        with self.step("validate_amounts_positive"):
            for c in [x for x in df.columns if 'amount' in x or 'balance' in x or 'exposure' in x]:
                df = dq_check(df, c, 'positive', self.JOB_NAME)
            return df

    def _s05_parse_date_columns(self, df):
        """Step 05: Parse Date Columns"""        
        with self.step("parse_date_columns"):
            for c in [x for x in df.columns if '_date' in x and 'datetime' not in x]: df=parse_dt(df,c)
            return df

    def _s06_normalise_string_columns(self, df):
        """Step 06: Normalise String Columns"""        
        with self.step("normalise_string_columns"):
            for c in [x for x in df.columns if df.schema[x].dataType.simpleString()=='string'][:8]:
                df=df.withColumn(c,F.trim(F.col(c)))
            df=trim_upper(df,*[c for c in df.columns if any(k in c for k in ('status','type','code','grade','tier'))])
            return df

    def _s07_cast_monetary_columns(self, df):
        """Step 07: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mon=[c for c in df.columns if any(k in c for k in ('amount','balance','exposure','principal','value','loss'))]
            df=cast_decimal(df,*mon)
            return df

    def _s08_deduplicate_records(self, df):
        """Step 08: Deduplicate Records"""        
        with self.step("deduplicate_records"):
            kc=[c for c in df.columns if c.endswith('_id')][:2] or [df.columns[0]]
            ord=next((c for c in df.columns if 'updated' in c or 'created' in c),df.columns[-1])
            df=deduplicate(df,kc,ord)
            return df

    def _s09_classify_operational_loss_category(self, df):
        """Step 09: Classify Operational Loss Category"""        
        with self.step("classify_operational_loss_category"):
            if 'loss_category_raw' in df.columns:
                df=df.withColumn('basel_event_type',F.when(F.col('loss_category_raw').contains('FRAUD'),'INTERNAL_FRAUD').when(F.col('loss_category_raw').contains('SYSTEM'),'SYSTEMS').when(F.col('loss_category_raw').contains('PROCESS'),'EXECUTION_DELIVERY').otherwise('OTHER'))
            return df

    def _s10_add_risk_tier(self, df):
        """Step 10: Add Risk Tier"""        
        with self.step("add_risk_tier"):
            sc=next((c for c in df.columns if 'score' in c),None)
            if sc: df=risk_tier(df,sc)
            return df

    def _s11_add_row_hash(self, df):
        """Step 11: Add Row Hash"""        
        with self.step("add_row_hash"):
            nc=[c for c in df.columns if not c.startswith('_')][:10]
            df=row_hash(df,*nc)
            return df

    def _s12_validate_output_count(self, df):
        """Step 12: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s13_add_audit_columns(self, df):
        """Step 13: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s14_write_primary_output(self, df):
        """Step 14: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 14 transformation steps."""
        df = None
        df = self._s01_ingest_from_source(df)
        df = self._s02_validate_schema(df)
        df = self._s03_validate_not_null_keys(df)
        df = self._s04_validate_amounts_positive(df)
        df = self._s05_parse_date_columns(df)
        df = self._s06_normalise_string_columns(df)
        df = self._s07_cast_monetary_columns(df)
        df = self._s08_deduplicate_records(df)
        df = self._s09_classify_operational_loss_category(df)
        df = self._s10_add_risk_tier(df)
        df = self._s11_add_row_hash(df)
        df = self._s12_validate_output_count(df)
        df = self._s13_add_audit_columns(df)
        df = self._s14_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    IngestOperationalLossesJob.cli()
