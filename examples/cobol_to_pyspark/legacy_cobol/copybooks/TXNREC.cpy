      *================================================================*
      * COPYBOOK : TXNREC                                              *
      * DESC     : DAILY CORE-BANKING TRANSACTION EXTRACT - 80 BYTES   *
      * FILE     : PROD.CBS.TXN.DAILY (RECFM=FB, LRECL=80)             *
      * AMOUNT   : ZONED DECIMAL, SIGN TRAILING OVERPUNCH ({A-I / }J-R)*
      *================================================================*
       01  TXN-RECORD.
           05  TXN-BRANCH-CODE         PIC X(04).
           05  TXN-ACCOUNT-ID          PIC 9(10).
           05  TXN-TYPE                PIC X(02).
               88  TXN-CREDIT                    VALUE 'CR'.
               88  TXN-DEBIT                     VALUE 'DR'.
               88  TXN-FEE                       VALUE 'FE'.
               88  TXN-REVERSAL                  VALUE 'RV'.
           05  TXN-DATE                PIC 9(08).
           05  TXN-AMOUNT              PIC S9(09)V99.
           05  TXN-CHANNEL             PIC X(03).
           05  TXN-STATUS              PIC X(01).
               88  TXN-POSTED                    VALUE 'P'.
               88  TXN-REJECTED                  VALUE 'R'.
           05  TXN-REF-NO              PIC X(12).
           05  FILLER                  PIC X(29).
