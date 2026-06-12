/* %doit macro for rolling security betas
   Derived from "Security betas with macros 2017-05-26.sas"
   Loops over monthly observation rows, extracts each security's
   6-month trailing daily returns, merges with FF factors, and
   estimates market beta via PROC REG. Results appended to 'final'.
   Adapted to run with inline mock data. */

/* ---- Count monthly observations for macro ---- */
proc sql noprint;
    select count(*) into :mon from Monthlydata;
quit;

options symbolgen;

/* ---- %doit macro: rolling beta estimation ---- */
%macro doit;
%do i = 1 %to &mon;

    proc sql;
        select permno into :pm from Monthlydata where nrow = &i;
    quit;

    proc sql;
        select date1 into :dt from Monthlydata where nrow = &i;
    quit;

    proc sql;
        select past6mdate1 into :dt125 from Monthlydata where nrow = &i;
    quit;

    /* Extract trailing daily returns for this security in the 6-month window */
    data new;
        set Dailystockdata;
        if permno = &pm;
        if date <= &dt;
        if date > &dt125;
    run;

    /* Merge with FF factors */
    proc sql;
        create table new as
        select distinct a.*, b.Mkt_RF, b.rf,
               a.ret - b.rf as Exret
        from new as a, ff as b
        where a.date = b.date
        order by a.permno, a.date;
    quit;

    proc sort data=new; by permno date; run;

    /* Estimate market beta via OLS */
    proc reg data=new noprint tableout outest=Alpha;
        by permno;
        model Exret = MKT_RF;
    quit;

    data Beta;
        set Alpha;
        where _Type_ in ('PARMS');
        keep permno _Type_ Mkt_RF;
        if _Type_ = 'PARMS' then Beta = Mkt_RF;
        rename Mkt_RF = Beta;
        rename _Type_ = Stat;
    run;

    proc append data=Beta base=final; run;

%end;
%mend doit;

%doit

/* ---- Print rolling beta results ---- */
proc print data=final noobs;
    title 'Rolling Market Betas from %doit Macro';
    var permno Stat Beta;
    format Beta 8.4;
run;
