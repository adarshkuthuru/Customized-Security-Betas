/* Beta portfolio ranking - derived from "Security betas 2017-05-29.sas"
   Sorts securities by beta and forms ranked portfolios using PROC RANK.
   Computes average portfolio betas and prints the cross-sectional summary.
   Adapted to run with inline mock data. */

/* ---- Step 1: Add end-of-month date and sort by beta ---- */
data final;
    set final;
    date1 = intnx("month", endmonth, 0, "E");
    format date1 date9.;
run;

proc sort data=final; by date1 beta; run;

/* ---- Step 2: Rank securities into 5 portfolios by beta ---- */
proc rank data=final groups=5 out=Beta_pf;
    by date1;
    var Beta;
    ranks Rank_Beta;
run;

data Beta_pf;
    set Beta_pf;
    Rank_Beta = Rank_Beta + 1;
run;

/* ---- Step 3: Compute average beta per portfolio ---- */
proc sql;
    create table method1 as
    select distinct a.date1, a.Rank_Beta, mean(a.Beta) as PortBeta
    from Beta_pf as a
    group by date1, Rank_Beta;
quit;

/* ---- Step 4: Assign portfolio betas to all securities ---- */
proc sql;
    create table portbeta1 as
    select distinct a.permno, a.date1, a.beta, a.Rank_Beta, b.portbeta
    from Beta_pf as a, method1 as b
    where a.date1 = b.date1 and a.Rank_Beta = b.Rank_Beta
    order by a.date1, a.beta;
quit;

/* ---- Step 5: Print portfolio ranking results ---- */
proc print data=method1 noobs;
    title 'Average Beta by Portfolio Rank and Month';
    var date1 Rank_Beta PortBeta;
    format date1 date9. PortBeta 8.4;
run;

/* ---- Step 6: Summary of portfolio construction ---- */
proc means data=Beta_pf n mean std min max;
    title 'Distribution of Securities Across Beta Portfolios';
    class Rank_Beta;
    var Beta;
run;

/* ---- Step 7: PROC FREQ on portfolio composition ---- */
proc freq data=Beta_pf;
    title 'Count of Securities per Portfolio per Month';
    tables date1 * Rank_Beta / norow nocol nopct;
    format date1 date9.;
run;
