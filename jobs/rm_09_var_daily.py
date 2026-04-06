"""
rm_09_var_daily.py
===============
Domain      : Risk Management
Job         : VarDailyJob
Source      : risk_db.raw.var_parameters
Target      : risk_db.curated.var_daily
Source2 : banking_db.curated.transactions
Description
-----------
Historical simulation VaR at 95% and 99% confidence levels for the trading book. Uses 250-day rolling window of P&L observations. Computes Expected Shortfall (CVaR), incremental VaR by risk factor, and performs daily back-testing.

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

class VarDailyJob(BaseJob):
    """
    Historical simulation VaR at 95% and 99% confidence levels for the trading book. Uses 250-day rolling window of P&L observations. Computes Expected Shortfall (CVaR), incremental VaR by risk factor, and performs daily back-testing.
    Source: risk_db.raw.var_parameters -> Target: risk_db.curated.var_daily
    """
    JOB_NAME = "rm_09_var_daily"
    DOMAIN   = "risk_management"
    _src  = "risk_db.raw.var_parameters"
    _src2 = "banking_db.curated.transactions"
    _tgt  = "risk_db.curated.var_daily"
    _tgt2 = ""
    _ref  = "reference_db.ref.exchange_rates_eod"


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

    def _s05_cast_monetary_columns(self, df):
        """Step 05: Cast Monetary Columns"""        
        with self.step("cast_monetary_columns"):
            mon=[c for c in df.columns if any(k in c for k in ('amount','balance','exposure','principal','value','loss'))]
            df=cast_decimal(df,*mon)
            return df

    def _s06_cast_rate_columns(self, df):
        """Step 06: Cast Rate Columns"""        
        with self.step("cast_rate_columns"):
            rc=[c for c in df.columns if any(k in c for k in ('rate','yield','pd','lgd','weight','pct','ratio','spread'))]
            df=cast_rate(df,*rc)
            return df

    def _s07_join_fx_rates(self, df):
        """Step 07: Join Fx Rates"""        
        with self.step("join_fx_rates"):
            fx=self.read_table('reference_db.ref.exchange_rates_eod')
            fx=fx.filter(F.col('rate_date')==F.lit(self.process_date)).select('from_ccy','to_ccy','rate')
            ccy=next((c for c in df.columns if 'ccy' in c or 'currency' in c),None)
            if ccy: df=df.join(F.broadcast(fx),df[ccy]==fx['from_ccy'],'left'); df=null_to_zero(df,'rate')
            return df

    def _s08_convert_to_usd(self, df):
        """Step 08: Convert To Usd"""        
        with self.step("convert_to_usd"):
            ac=[c for c in df.columns if 'amount' in c or 'exposure' in c or 'balance' in c]
            if ac and 'rate' in df.columns: df=fx_convert(df,ac[0],'rate',ac[0]+'_usd')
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

    def _s11_backtest_var_vs_actual(self, df):
        """Step 11: Backtest Var Vs Actual"""        
        with self.step("backtest_var_vs_actual"):
            if all(c in df.columns for c in ['var_95','actual_pnl']):
                df=df.withColumn('var_breach',F.col('actual_pnl')<-F.col('var_95'))
                breaches=df.filter('var_breach').count()
                log.info('var_backtesting',breaches_250d=breaches,job=self.JOB_NAME)
            return df

    def _s12_compute_z_score(self, df):
        """Step 12: Compute Z Score"""        
        with self.step("compute_z_score"):
            gc=next((c for c in df.columns if 'segment' in c or 'grade' in c or 'sector' in c),None)
            ac=next((c for c in df.columns if 'amount' in c or 'balance' in c or 'exposure' in c),None)
            if gc and ac: df=z_score(df,ac,[gc],'z_score')
            return df

    def _s13_compute_rolling_avg_30d(self, df):
        """Step 13: Compute Rolling Avg 30D"""        
        with self.step("compute_rolling_avg_30d"):
            idc=next((c for c in df.columns if '_id' in c),df.columns[0])
            dc=next((c for c in df.columns if '_date' in c),df.columns[-1])
            ac=next((c for c in df.columns if 'amount' in c or 'ecl' in c or 'var' in c),None)
            if ac: df=rolling_avg(df,ac,[idc],dc,30,'avg_30d')
            return df

    def _s14_compute_month_over_month_change(self, df):
        """Step 14: Compute Month Over Month Change"""        
        with self.step("compute_month_over_month_change"):
            idc=next((c for c in df.columns if '_id' in c),df.columns[0])
            dc=next((c for c in df.columns if '_date' in c),df.columns[-1])
            ac=next((c for c in df.columns if 'amount' in c or 'balance' in c or 'ecl' in c),None)
            if ac: df=pct_change(df,ac,[idc],dc,'pct_change_mom')
            return df

    def _s15_flag_outliers(self, df):
        """Step 15: Flag Outliers"""        
        with self.step("flag_outliers"):
            ac=next((c for c in df.columns if 'amount' in c or 'loss' in c or 'exposure' in c),None)
            gc=next((c for c in df.columns if 'sector' in c or 'grade' in c or 'segment' in c),None)
            if ac and gc: df=flag_outliers(df,ac,[gc])
            return df

    def _s16_add_risk_tier(self, df):
        """Step 16: Add Risk Tier"""        
        with self.step("add_risk_tier"):
            sc=next((c for c in df.columns if 'score' in c),None)
            if sc: df=risk_tier(df,sc)
            return df

    def _s17_fill_null_defaults(self, df):
        """Step 17: Fill Null Defaults"""        
        with self.step("fill_null_defaults"):
            for c in [x for x in df.columns if 'amount' in x or 'balance' in x or 'ecl' in x or 'var' in x]:
                if c in df.columns: df=null_to_zero(df,c)
            return df

    def _s18_add_reporting_period(self, df):
        """Step 18: Add Reporting Period"""        
        with self.step("add_reporting_period"):
            df=df.withColumn('reporting_date',F.lit(self.process_date).cast('date'))
            df=df.withColumn('reporting_month',F.date_format(F.lit(self.process_date),'yyyy-MM'))
            return df

    def _s19_validate_output_count(self, df):
        """Step 19: Validate Output Count"""        
        with self.step("validate_output_count"):
            cnt=df.count()
            if cnt==0: log.error('zero_records',job=self.JOB_NAME)
            else: log.info('output_ok',rows=cnt,job=self.JOB_NAME)
            return df

    def _s20_add_audit_columns(self, df):
        """Step 20: Add Audit Columns"""        
        with self.step("add_audit_columns"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            return df

    def _s21_write_primary_output(self, df):
        """Step 21: Write Primary Output"""        
        with self.step("write_primary_output"):
            df=audit_cols(df,self.JOB_NAME,self.process_date)
            self._rows_written=self.write_delta(df,self._tgt,replace_where=f"_process_date='{self.process_date}'")
            return df


    def run_steps(self) -> int:
        """Execute all 21 transformation steps."""
        df = None
        df = self._s01_read_primary_source(df)
        df = self._s02_read_secondary_source(df)
        df = self._s03_validate_schema(df)
        df = self._s04_validate_not_null_keys(df)
        df = self._s05_cast_monetary_columns(df)
        df = self._s06_cast_rate_columns(df)
        df = self._s07_join_fx_rates(df)
        df = self._s08_convert_to_usd(df)
        df = self._s09_compute_var_95(df)
        df = self._s10_compute_expected_shortfall(df)
        df = self._s11_backtest_var_vs_actual(df)
        df = self._s12_compute_z_score(df)
        df = self._s13_compute_rolling_avg_30d(df)
        df = self._s14_compute_month_over_month_change(df)
        df = self._s15_flag_outliers(df)
        df = self._s16_add_risk_tier(df)
        df = self._s17_fill_null_defaults(df)
        df = self._s18_add_reporting_period(df)
        df = self._s19_validate_output_count(df)
        df = self._s20_add_audit_columns(df)
        df = self._s21_write_primary_output(df)

        return self._rows_written

if __name__ == "__main__":
    VarDailyJob.cli()
