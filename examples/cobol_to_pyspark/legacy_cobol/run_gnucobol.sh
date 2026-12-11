#!/usr/bin/env bash
# Compile and run the legacy COBOL batch off-host with GnuCOBOL (apt install gnucobol).
#   usage: legacy_cobol/run_gnucobol.sh [input.dat] [output.csv]
# -fsign=EBCDIC makes zoned-decimal signs use mainframe overpunch ({A-I / }J-R).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
IN="${1:-$HERE/../data/TXN_DAILY.dat}"
OUT="${2:-$HERE/../output/gnucobol_output.csv}"
BUILD="$(mktemp -d)"
trap 'rm -rf "$BUILD"' EXIT
mkdir -p "$(dirname "$OUT")"
cobc -x -fsign=EBCDIC -I "$HERE/copybooks" -o "$BUILD/txnbagg" "$HERE/TXN_BATCH_AGG.cbl"
TXNIN="$IN" SUMOUT="$OUT" SORTWK1="$BUILD/sortwk" "$BUILD/txnbagg"
echo "GnuCOBOL output written -> $OUT"
