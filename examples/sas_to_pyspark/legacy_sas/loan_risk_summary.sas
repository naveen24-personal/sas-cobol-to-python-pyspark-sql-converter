/*=====================================================================
  PROGRAM : LOAN_RISK_SUMMARY.SAS
  SYSTEM  : Retail Credit Risk - Monthly Portfolio Delinquency MIS
  PURPOSE : Build loan-level repayment performance from the installment
            ledger (BY-group / RETAIN), bucket every loan by worst
            days-past-due (DPD), and publish a region x product x bucket
            risk summary for the monthly credit-risk committee pack.
  INPUTS  : customers.csv, loans.csv, payments.csv
  OUTPUT  : sas_output.csv  (RISK_SUMMARY)
  NOTES   : Legacy production job - migrated to PySpark in
            ../pyspark_migration/loan_risk_summary.py
=====================================================================*/

/*---------------------------- Parameters ---------------------------*/
%LET as_of_date    = '31DEC2025'd;   /* reporting cut-off                 */
%LET min_principal = 25000;          /* exclude micro-loans from MIS      */
%LET bkt1          = 29;             /* upper bound of 01-29 DPD bucket   */
%LET bkt2          = 59;             /* upper bound of 30-59 DPD bucket   */
%LET bkt3          = 89;             /* upper bound of 60-89 DPD bucket   */
%LET indir         = /data/risk/in;
%LET outdir        = /data/risk/out;

/*---------------------------- Ingestion ----------------------------*/
PROC IMPORT DATAFILE="&indir/customers.csv" OUT=work.customers DBMS=CSV REPLACE;
  GUESSINGROWS=MAX;
RUN;

PROC IMPORT DATAFILE="&indir/loans.csv" OUT=work.loans DBMS=CSV REPLACE;
  GUESSINGROWS=MAX;
RUN;

DATA work.payments;
  INFILE "&indir/payments.csv" DSD FIRSTOBS=2 TRUNCOVER;
  INPUT payment_id :$12. loan_id :$10. installment_no
        due_date :YYMMDD10. paid_date :YYMMDD10.
        amount_due amount_paid;
  FORMAT due_date paid_date DATE9.;
RUN;

/*---- Only installments that have fallen due by the reporting date ---*/
PROC SORT DATA=work.payments (WHERE=(due_date <= &as_of_date))
          OUT=work.pmt_sorted;
  BY loan_id due_date installment_no;
RUN;

/*------------------ Loan-level performance (BY group) ---------------*/
DATA work.loan_perf (KEEP=loan_id n_installments cum_due cum_paid
                          max_dpd missed_cnt dq_bucket);
  SET work.pmt_sorted;
  BY loan_id;

  LENGTH dq_bucket $10;
  RETAIN n_installments cum_due cum_paid max_dpd missed_cnt;

  IF FIRST.loan_id THEN DO;
    n_installments = 0;
    cum_due        = 0;
    cum_paid       = 0;
    max_dpd        = 0;
    missed_cnt     = 0;
  END;

  /* Days past due for this installment */
  IF MISSING(paid_date) THEN dpd = &as_of_date - due_date;
  ELSE                       dpd = paid_date  - due_date;
  dpd = MAX(dpd, 0);

  /* Sum statements: missing amount_paid is treated as 0 */
  n_installments + 1;
  cum_due        + amount_due;
  cum_paid       + amount_paid;
  max_dpd        = MAX(max_dpd, dpd);
  IF SUM(amount_paid, 0) < amount_due THEN missed_cnt + 1;

  IF LAST.loan_id THEN DO;
    SELECT;
      WHEN (max_dpd = 0)      dq_bucket = 'CURRENT';
      WHEN (max_dpd <= &bkt1) dq_bucket = '01-29 DPD';
      WHEN (max_dpd <= &bkt2) dq_bucket = '30-59 DPD';
      WHEN (max_dpd <= &bkt3) dq_bucket = '60-89 DPD';
      OTHERWISE               dq_bucket = '90+ NPA';
    END;
    OUTPUT;
  END;
RUN;

/*------------------------ Enrichment (PROC SQL) ---------------------*/
PROC SQL;
  CREATE TABLE work.loan_enriched AS
  SELECT  l.loan_id,
          l.customer_id,
          c.region,
          l.product_type,
          l.principal,
          c.credit_score,
          p.n_installments,
          p.cum_due,
          p.cum_paid,
          p.max_dpd,
          p.missed_cnt,
          p.dq_bucket,
          MAX(l.principal - p.cum_paid, 0) AS outstanding
  FROM    work.loans      AS l
          INNER JOIN work.loan_perf  AS p ON l.loan_id     = p.loan_id
          INNER JOIN work.customers  AS c ON l.customer_id = c.customer_id
  WHERE   l.principal  >= &min_principal
    AND   l.loan_status NE 'WRITTEN_OFF';

/*------------------------ Committee summary -------------------------*/
  CREATE TABLE work.risk_summary AS
  SELECT  region,
          product_type,
          dq_bucket,
          COUNT(*)                                   AS loan_count,
          ROUND(SUM(principal),   0.01)              AS total_principal,
          ROUND(SUM(cum_due),     0.01)              AS total_due,
          ROUND(SUM(cum_paid),    0.01)              AS total_paid,
          ROUND(SUM(outstanding), 0.01)              AS total_outstanding,
          ROUND(MEAN(credit_score), 0.01)            AS avg_credit_score,
          MAX(max_dpd)                               AS worst_dpd,
          SUM(missed_cnt)                            AS missed_installments,
          ROUND(SUM(cum_paid) / SUM(cum_due), 0.0001) AS collection_rate
  FROM    work.loan_enriched
  GROUP BY region, product_type, dq_bucket
  ORDER BY region, product_type, dq_bucket;
QUIT;

PROC EXPORT DATA=work.risk_summary
            OUTFILE="&outdir/sas_output.csv" DBMS=CSV REPLACE;
RUN;
