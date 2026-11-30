#!/usr/bin/env python3
"""
Step 5 (as-is): STAND-IN for the customer's existing edge-node script, so Scenario 2 can be demoed end to end.
Replace with the real script; Airflow only cares that it exits non-zero on failure and writes the audit row
that verify_load checks.

Single-process: reads every CSV in --input-dir, validates row by row, loads SQL Server through pyodbc.
This is the piece the Spark job (spark/csv_validate_transform_to_mssql.py) replaces.

Usage: etl_to_mssql.py --input-dir DIR --batch-id ID --load-run-id RUN_ID   (expects edge.env to be sourced)
"""
import argparse
import csv
import glob
import os
import re
import sys
from datetime import datetime
from decimal import Decimal, InvalidOperation

import pyodbc

COLUMNS = ["txn_id", "account_id", "txn_ts", "amount", "currency", "merchant", "status",
           "source_file", "txn_date", "is_large_txn", "batch_id", "load_run_id", "loaded_at"]


def validate(row):
    """Returns the typed tuple prefix, or None if the row is rejected."""
    try:
        txn_id, account_id, ts, amount, currency, merchant, status = (v.strip() for v in row)
        if not re.fullmatch(r"TXN\d{8}", txn_id) or not re.fullmatch(r"ACC\d{6}", account_id):
            return None
        ts = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
        amount = Decimal(amount).quantize(Decimal("0.01"))
        currency, status = currency.upper(), status.upper()
        if abs(amount) > 1_000_000 or currency not in {"USD", "EUR", "GBP", "CAD"} \
                or status not in {"APPROVED", "DECLINED", "PENDING", "REVERSED"}:
            return None
        return txn_id, account_id, ts, amount, currency, merchant or None, status
    except (ValueError, InvalidOperation):
        return None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input-dir", required=True)
    p.add_argument("--batch-id", required=True)
    p.add_argument("--load-run-id", required=True)
    args = p.parse_args()

    now = datetime.utcnow()
    rows, seen, rows_in = [], set(), 0
    for path in sorted(glob.glob(os.path.join(args.input_dir, "*.csv"))):
        with open(path, newline="") as fh:
            reader = csv.reader(fh)
            next(reader, None)
            for raw in reader:
                rows_in += 1
                rec = validate(raw)
                if rec is None or rec[0] in seen:
                    continue
                seen.add(rec[0])
                rows.append(rec + (os.path.basename(path), rec[2].date(), abs(rec[3]) >= 10000,
                                   args.batch_id, args.load_run_id, now))
    print(f"{rows_in} rows read, {len(rows)} valid, {rows_in - len(rows)} rejected")

    with open(os.environ["MSSQL_PASSWORD_FILE"]) as fh:
        password = fh.read().strip()
    conn = pyodbc.connect(f"{os.environ['MSSQL_ODBC_DSN']};UID={os.environ['MSSQL_USER']};PWD={password}",
                          autocommit=False)
    try:
        cur = conn.cursor()
        cur.fast_executemany = True
        cur.execute("TRUNCATE TABLE dbo.stg_transactions")
        if rows:
            cur.executemany(f"INSERT INTO dbo.stg_transactions ({', '.join(COLUMNS)}) "
                            f"VALUES ({', '.join('?' * len(COLUMNS))})", rows)
        updates = ", ".join(f"t.{c} = s.{c}" for c in COLUMNS[1:])
        cur.execute(f"MERGE dbo.transactions AS t USING dbo.stg_transactions AS s ON t.txn_id = s.txn_id "
                    f"WHEN MATCHED THEN UPDATE SET {updates} "
                    f"WHEN NOT MATCHED THEN INSERT ({', '.join(COLUMNS)}) "
                    f"VALUES ({', '.join('s.' + c for c in COLUMNS)});")
        cur.execute("INSERT INTO dbo.etl_batch_audit (load_run_id, batch_id, rows_in, rows_valid, rows_rejected, "
                    "loaded_at) VALUES (?, ?, ?, ?, ?, SYSUTCDATETIME())",
                    args.load_run_id, args.batch_id, rows_in, len(rows), rows_in - len(rows))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
