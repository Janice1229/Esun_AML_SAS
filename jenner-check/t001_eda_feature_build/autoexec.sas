options obs=100; /* cap input rows for the captured run */

/* small mock tables with the column shapes 02_EDA_Data.sas reads
   (stand-ins for the CSVs imported by 01_Import_Data.txt) */
data work.cust;
  input cust_id $ alert_key risk_rank occupation_code total_asset AGE;
  datalines;
C1 101 1 5 1000000 35
C1 102 1 5 1000000 35
C2 103 2 7 250000 52
C3 104 3 2 80000 28
C4 105 1 9 500000 41
C5 201 2 3 120000 33
C6 202 1 4 900000 60
;
run;
data work.target;
  input alert_key sar_flag;
  datalines;
101 0
102 1
103 0
104 1
105 0
;
run;
data work.alert_date;
  input alert_key date;
  datalines;
101 380
102 390
103 385
104 388
105 392
;
run;
data work.valid_alert;
  input alert_key date;
  datalines;
201 391
202 393
;
run;
data work.ccba;
  input cust_id $ byymm lupay cycam usgam clamt csamt inamt cucsm cucah;
  datalines;
C1 370 1 1000 500 2000 100 50 3 1
C1 385 1 1200 600 2000 120 60 4 1
C2 380 0 800 300 1500 90 40 2 0
C3 375 1 400 200 900 30 10 1 0
C5 380 1 300 100 800 20 10 1 0
;
run;
data work.cdtx;
  input cust_id $ date amt country cur_type;
  datalines;
C1 370 100 1 1
C1 375 250 2 1
C1 392 90 1 2
C2 380 400 1 1
C3 380 75 3 1
C4 390 60 1 1
C5 385 55 2 1
C6 390 80 1 1
;
run;
data work.dp;
  input cust_id $ tx_date tx_amt exchg_rate debit_credit $ tx_type info_asset_code fiscTxId $ cross_bank ATM;
  datalines;
C1 370 1000 1 CR 1 12 F1 0 0
C1 375 200 1 DB 2 13 F2 1 0
C1 380 300 1 DB 2 12 F1 0 1
C1 392 150 1 CR 1 13 F2 1 0
C2 380 500 1 CR 1 12 F1 1 0
C2 384 120 1 DB 2 13 F2 0 1
C3 380 90 1 DB 2 12 F2 0 0
C4 390 700 1 CR 1 12 F1 1 0
C5 385 60 1 DB 2 13 F1 0 1
C6 390 80 1 CR 1 12 F2 0 0
;
run;
data work.remi;
  input cust_id $ trans_date trade_amount_usd;
  datalines;
C1 380 1000
C2 382 500
C3 386 250
C5 388 100
;
run;
