      *================================================================*
       IDENTIFICATION DIVISION.
       PROGRAM-ID.    TXNBAGG.
       AUTHOR.        CORE-BANKING-BATCH.
      *----------------------------------------------------------------*
      * NIGHTLY BATCH: SORTS THE DAILY TRANSACTION EXTRACT BY BRANCH / *
      * ACCOUNT AND WRITES ONE SUMMARY LINE PER ACCOUNT USING A TWO-   *
      * LEVEL CONTROL BREAK (BRANCH -> ACCOUNT). REJECTED ITEMS ARE    *
      * COUNTED BUT EXCLUDED FROM MONETARY TOTALS.                     *
      *   CR        : CREDIT  (+)                                      *
      *   DR / FE   : DEBIT / FEE (-)                                  *
      *   RV        : REVERSAL, SIGNED AMOUNT APPLIED AS-IS            *
      * MIGRATED TO PYSPARK: ../pyspark_migration/txn_batch_agg.py     *
      *----------------------------------------------------------------*
       ENVIRONMENT DIVISION.
       INPUT-OUTPUT SECTION.
       FILE-CONTROL.
      *    MAINFRAME: RECFM=FB LRECL=80. OFF-HOST (GNUCOBOL) THE EXTRACT
      *    IS DELIVERED AS 80-BYTE NEWLINE-TERMINATED RECORDS.
           SELECT TXN-IN       ASSIGN TO TXNIN
                               ORGANIZATION IS LINE SEQUENTIAL.
           SELECT SORT-WORK    ASSIGN TO SORTWK1.
           SELECT SUMMARY-OUT  ASSIGN TO SUMOUT
                               ORGANIZATION IS LINE SEQUENTIAL.

       DATA DIVISION.
       FILE SECTION.
       FD  TXN-IN
           RECORD CONTAINS 80 CHARACTERS.
           COPY TXNREC.

       SD  SORT-WORK.
       01  SORT-REC.
           05  SR-BRANCH-CODE          PIC X(04).
           05  SR-ACCOUNT-ID           PIC 9(10).
           05  SR-TYPE                 PIC X(02).
           05  SR-DATE                 PIC 9(08).
           05  SR-AMOUNT               PIC S9(09)V99.
           05  SR-CHANNEL              PIC X(03).
           05  SR-STATUS               PIC X(01).
           05  SR-REF-NO               PIC X(12).
           05  FILLER                  PIC X(29).

       FD  SUMMARY-OUT.
       01  SUMMARY-LINE                PIC X(200).

       WORKING-STORAGE SECTION.
       01  WS-FLAGS.
           05  WS-EOF                  PIC X(01) VALUE 'N'.
               88  END-OF-SORT                   VALUE 'Y'.
           05  WS-FIRST-REC            PIC X(01) VALUE 'Y'.

       01  WS-PREV-KEYS.
           05  WS-PREV-BRANCH          PIC X(04).
           05  WS-PREV-ACCOUNT         PIC 9(10).

       01  WS-ACCT-TOTALS.
           05  WS-TXN-COUNT            PIC 9(07)        COMP-3.
           05  WS-POSTED-COUNT         PIC 9(07)        COMP-3.
           05  WS-REJECTED-COUNT       PIC 9(07)        COMP-3.
           05  WS-TOT-CREDITS          PIC S9(13)V99    COMP-3.
           05  WS-TOT-DEBITS           PIC S9(13)V99    COMP-3.
           05  WS-TOT-REVERSALS        PIC S9(13)V99    COMP-3.
           05  WS-NET-AMOUNT           PIC S9(13)V99    COMP-3.
           05  WS-FIRST-DATE           PIC 9(08).
           05  WS-LAST-DATE            PIC 9(08).

       01  WS-BRANCH-TOTALS.
           05  WS-BR-ACCOUNTS          PIC 9(07)        COMP-3.
           05  WS-BR-NET               PIC S9(15)V99    COMP-3.

       01  WS-EDIT.
           05  WS-PTR                  PIC 9(04)        COMP.
           05  WS-LEAD                 PIC 9(04)        COMP.
           05  WS-E-COUNT              PIC Z(6)9.
           05  WS-E-AMT                PIC -(13)9.99.

       PROCEDURE DIVISION.
       0000-MAIN.
           OPEN OUTPUT SUMMARY-OUT
           MOVE SPACES TO SUMMARY-LINE
           STRING 'branch_code,account_id,txn_count,posted_count,'
                  'rejected_count,total_credits,total_debits,'
                  'total_reversals,net_amount,first_txn_date,'
                  'last_txn_date'
                  DELIMITED BY SIZE INTO SUMMARY-LINE
           END-STRING
           WRITE SUMMARY-LINE
           SORT SORT-WORK
                ON ASCENDING KEY SR-BRANCH-CODE SR-ACCOUNT-ID
                                 SR-DATE SR-REF-NO
                USING TXN-IN
                OUTPUT PROCEDURE IS 1000-PROCESS-SORTED
           CLOSE SUMMARY-OUT
           STOP RUN.

       1000-PROCESS-SORTED.
           PERFORM 1100-RETURN-REC
           PERFORM UNTIL END-OF-SORT
              IF WS-FIRST-REC = 'Y'
                 PERFORM 2000-START-BRANCH
                 PERFORM 2100-START-ACCOUNT
                 MOVE 'N' TO WS-FIRST-REC
              ELSE
                 IF SR-BRANCH-CODE NOT = WS-PREV-BRANCH
                    PERFORM 3100-END-ACCOUNT
                    PERFORM 3000-END-BRANCH
                    PERFORM 2000-START-BRANCH
                    PERFORM 2100-START-ACCOUNT
                 ELSE
                    IF SR-ACCOUNT-ID NOT = WS-PREV-ACCOUNT
                       PERFORM 3100-END-ACCOUNT
                       PERFORM 2100-START-ACCOUNT
                    END-IF
                 END-IF
              END-IF
              PERFORM 2200-ACCUMULATE
              PERFORM 1100-RETURN-REC
           END-PERFORM
           IF WS-FIRST-REC = 'N'
              PERFORM 3100-END-ACCOUNT
              PERFORM 3000-END-BRANCH
           END-IF.

       1100-RETURN-REC.
           RETURN SORT-WORK
               AT END SET END-OF-SORT TO TRUE
           END-RETURN.

       2000-START-BRANCH.
           MOVE SR-BRANCH-CODE TO WS-PREV-BRANCH
           INITIALIZE WS-BRANCH-TOTALS.

       2100-START-ACCOUNT.
           MOVE SR-ACCOUNT-ID  TO WS-PREV-ACCOUNT
           INITIALIZE WS-ACCT-TOTALS
           MOVE 99999999       TO WS-FIRST-DATE
           MOVE ZERO           TO WS-LAST-DATE.

       2200-ACCUMULATE.
           ADD 1 TO WS-TXN-COUNT
           IF SR-STATUS = 'R'
              ADD 1 TO WS-REJECTED-COUNT
           ELSE
              ADD 1 TO WS-POSTED-COUNT
              EVALUATE SR-TYPE
                 WHEN 'CR'
                    ADD SR-AMOUNT TO WS-TOT-CREDITS
                    ADD SR-AMOUNT TO WS-NET-AMOUNT
                 WHEN 'DR'
                 WHEN 'FE'
                    ADD SR-AMOUNT TO WS-TOT-DEBITS
                    SUBTRACT SR-AMOUNT FROM WS-NET-AMOUNT
                 WHEN 'RV'
                    ADD SR-AMOUNT TO WS-TOT-REVERSALS
                    ADD SR-AMOUNT TO WS-NET-AMOUNT
              END-EVALUATE
              IF SR-DATE < WS-FIRST-DATE
                 MOVE SR-DATE TO WS-FIRST-DATE
              END-IF
              IF SR-DATE > WS-LAST-DATE
                 MOVE SR-DATE TO WS-LAST-DATE
              END-IF
           END-IF.

       3000-END-BRANCH.
           DISPLAY 'BRANCH ' WS-PREV-BRANCH
                   ' ACCOUNTS=' WS-BR-ACCOUNTS
                   ' NET=' WS-BR-NET.

       3100-END-ACCOUNT.
           ADD 1             TO WS-BR-ACCOUNTS
           ADD WS-NET-AMOUNT TO WS-BR-NET
           MOVE SPACES TO SUMMARY-LINE
           MOVE 1      TO WS-PTR
           STRING WS-PREV-BRANCH ',' WS-PREV-ACCOUNT ','
                  DELIMITED BY SIZE
                  INTO SUMMARY-LINE WITH POINTER WS-PTR
           END-STRING
           MOVE WS-TXN-COUNT       TO WS-E-COUNT
           PERFORM 3200-APPEND-COUNT
           MOVE WS-POSTED-COUNT    TO WS-E-COUNT
           PERFORM 3200-APPEND-COUNT
           MOVE WS-REJECTED-COUNT  TO WS-E-COUNT
           PERFORM 3200-APPEND-COUNT
           MOVE WS-TOT-CREDITS     TO WS-E-AMT
           PERFORM 3300-APPEND-AMOUNT
           MOVE WS-TOT-DEBITS      TO WS-E-AMT
           PERFORM 3300-APPEND-AMOUNT
           MOVE WS-TOT-REVERSALS   TO WS-E-AMT
           PERFORM 3300-APPEND-AMOUNT
           MOVE WS-NET-AMOUNT      TO WS-E-AMT
           PERFORM 3300-APPEND-AMOUNT
      *    ACCOUNTS WITH ONLY REJECTED ITEMS HAVE NO POSTED DATES -> BLANK
           IF WS-POSTED-COUNT > 0
              STRING WS-FIRST-DATE ',' WS-LAST-DATE
                     DELIMITED BY SIZE
                     INTO SUMMARY-LINE WITH POINTER WS-PTR
              END-STRING
           ELSE
              STRING ',' DELIMITED BY SIZE
                     INTO SUMMARY-LINE WITH POINTER WS-PTR
              END-STRING
           END-IF
           WRITE SUMMARY-LINE.

       3200-APPEND-COUNT.
           MOVE ZERO TO WS-LEAD
           INSPECT WS-E-COUNT TALLYING WS-LEAD FOR LEADING SPACES
           STRING WS-E-COUNT(WS-LEAD + 1:) ','
                  DELIMITED BY SIZE
                  INTO SUMMARY-LINE WITH POINTER WS-PTR
           END-STRING.

       3300-APPEND-AMOUNT.
           MOVE ZERO TO WS-LEAD
           INSPECT WS-E-AMT TALLYING WS-LEAD FOR LEADING SPACES
           STRING WS-E-AMT(WS-LEAD + 1:) ','
                  DELIMITED BY SIZE
                  INTO SUMMARY-LINE WITH POINTER WS-PTR
           END-STRING.
