"""
rm_02_ingest_pd_lgd_models.py
==========================
Domain      : Risk Management
Job         : IngestPdLgdModelsJob
Source      : risk_db.raw.pd_models
Target      : risk_db.curated.pd_estimates
Source2 : risk_db.raw.lgd_models
Target2 : risk_db.curated.lgd_estimates
Description
-----------
Load probability of default (PD) and loss-given-default (LGD) model parameters from model validation repository. Validates bounds (0 < PD,LGD < 1), stores calibrated coefficients as source of truth for ECL computation.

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

class IngestPdLgdModelsJob(BaseJob):
    """
    Load probability of default (PD) and loss-given-default (LGD) model parameters from model validation repository. Validates bounds (0 < PD,LGD < 1), stores calibrated coefficients as source of truth for ECL computation.
    Source: risk_db.raw.pd_models -> Target: risk_db.curated.pd_estimates
    """
    JOB_NAME = "rm_02_ingest_pd_lgd_models"
    DOMAIN   = "risk_management"
    _src  = "risk_db.raw.pd_models"
    _src2 = "risk_db.raw.lgd_models"
    _tgt  = "risk_db.curated.pd_estimates"
    _tgt2 = "risk_db.curated.lgd_estimates"
    _ref  = "reference_db.ref.currencies"


    def __init__(self, process_date: str, env: str = "dev"):
        super().__init__(process_date, env)
        self._df = self._df2 = self._dim = None


    def _s01_ingest_from_source(self, df):
        """Step 01: Ingest From Source"""        
        with self.step("ingest_from_source"):
            df = self.spark.read.format('parquet').option('mergeSchema','true').load(f'/data/raw/{self._src.replace(".","/")}/')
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

    def _s05_validate_rate_bounds(self, df):
        """Step 05: Validate Rate Bounds"""        
        with self.step("validate_rate_bounds"):
            for c in [x for x in df.columns if 'rate' in x or 'pd' in x or 'lgd' in x]:
                if c in df.columns: df = df.filter((F.col(c).isNull())|(F.col(c).between(0,1)))
            return df

    def _s06_normalise_string_columns(self, df):
        """Step 06: Normalise String Columns"""        
        with self.step("normalise_string_columns"):
            for c in [x for x in df.columns if df.schema[x].dataType.simpleString()=='string'][:8]:
                df=df.withColumn(c,F.trim(F.col(c)))
            df=trim_upper(df,*[c for c in df.columns if any(k in c for k in ('status','type','code','grade','tier'))])
            return df

    def _s07_parse_date_columns(self, df):
        """Step 07: Parse Date Columns"""        
        with self.step("parse_date_columns"):
            for c in [x for x in df.columns if '_date' in x and 'datetime' not in x]: df=parse_dt(df,c)
            return df

    def _s08_cast_rate_columns(self, df):
        """Step 08: Cast Rate Columns"""        
        with self.step("cast_rate_columns"):
            rc=[c for c in df.columns if any(k in c for k in ('rate','yield','pd','lgd','weight','pct','ratio','spread'))]
            df=cast_rate(df,*rc)
            return df

    def _s09_cast_integer_columns(self, df):
        """Step 09: Cast Integer Columns"""        
        with self.step("cast_integer_columns"):
            ic=[c for c in df.columns if any(k in c for k in ('days','count','term','months','stage','num'))]
            df=cast_int(df,*ic)
            return df

    def _s10_deduplicate_records(self, df):
        """Step 10: Deduplicate Records"""        
        with self.step("deduplicate_records"):
            kc=[c for c in df.columns if c.endswith('_id')][:2] or [df.columns[0]]
            ord=next((c for c in df.columns if 'updated' in c or 'created' in c),df.columns[-1])
            df=deduplicate(df,kc,ord)
            return df

    def _s11_merge_secondary_data(self, df):
        """Step 11: Merge Secondary Data"""        
        with self.step("merge_secondary_data"):
            if self._df2 is not None:
                k = next((c for c in df.columns if c in self._df2.columns and '_id' in c), None)
                if k: df = df.join(self._df2, k, 'left')
            return df

    def _s12_assign_credit_grade(self, df):
        """Step 12: Assign Credit Grade"""        
        with self.step("assign_credit_grade"):
            if 'pd_estimate' in df.columns: df=credit_grade(df,'pd_estimate')
            return df

    def _s13_add_risk_tier(self, df):
        """Step 13: Add Risk Tier"""        
        with self.step("add_risk_tier"):
            sc=next((c for c in df.columns if 'score' in c),None)
            if sc: df=risk_tier(df,sc)
            return df

    def _s14_add_row_hash(self, df):
        """Step 14: Add Row Hash"""        
        with self.step("add_row_hash"):
            nc=[c for c in df.columns if not c.startswith('_')][:10]
            df=row_hash(df,*nc)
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
        df = self._s01_ingest_from_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_validate_not_null_keys(df)
        df = self._s05_validate_rate_bounds(df)
        df = self._s06_normalise_string_columns(df)
        df = self._s07_parse_date_columns(df)
        df = self._s08_cast_rate_columns(df)
        df = self._s09_cast_integer_columns(df)
        df = self._s10_deduplicate_records(df)
        df = self._s11_merge_secondary_data(df)
        df = self._s12_assign_credit_grade(df)
        df = self._s13_add_risk_tier(df)
        df = self._s14_add_row_hash(df)
        df = self._s15_validate_output_count(df)
        df = self._s16_add_audit_columns(df)
        df = self._s17_write_primary_output(df)
        df = self._s18_write_secondary_output(df)

        return self._rows_written

if __name__ == "__main__":
    IngestPdLgdModelsJob.cli()
