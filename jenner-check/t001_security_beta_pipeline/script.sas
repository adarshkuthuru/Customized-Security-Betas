/* Security betas pipeline - derived from "Security betas 2017-05-29.sas"
   Computes market betas (CAPM) for individual securities using
   daily excess returns regressed on Fama-French market factor.
   Adapted to run with inline mock data instead of CRSP/FF external libname. */

/* ---- Step 1: Combine daily stock returns with FF factors ---- */
proc sql;
    create table DailyStockData1 as
    select distinct a.permno, a.date, a.ret, a.endmonth, a.past6mdate,
           b.mkt_rf, b.rf,
           a.ret - b.rf as Exret
    from DailyStockData as a, ff as b
    where a.date = b.date
    order by a.permno, a.past6mdate, a.date;
quit;

/* ---- Step 2: Run PROC REG to estimate rolling market betas ---- */
proc sort data=DailyStockData1; by permno endmonth date; run;

proc reg data=DailyStockData1 noprint tableout outest=Alpha;
    by permno endmonth;
    model Exret = mkt_rf;
quit;

/* ---- Step 3: Extract beta coefficients ---- */
data Beta;
    set Alpha;
    where _Type_ in ('PARMS');
    keep permno endmonth _Type_ mkt_rf;
    if _Type_ = 'PARMS' then Beta = mkt_rf;
    rename mkt_rf = Beta;
    rename _Type_ = Stat;
run;

/* ---- Step 4: Print the estimated betas ---- */
proc print data=Beta noobs;
    title 'Estimated Market Betas by Security and Month';
    var permno endmonth Stat Beta;
    format endmonth date9.;
run;

/* ---- Step 5: Summary statistics on betas ---- */
proc means data=Beta n mean std min max;
    title 'Summary Statistics for Market Beta Estimates';
    var Beta;
run;
