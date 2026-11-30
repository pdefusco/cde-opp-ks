"""
Generate synthetic transaction CSVs for the POC, including a known share of bad rows so the
validation step has something to reject.

    # plain files (what lands on the Windows share)
    python sample_data/generate_csvs.py --out /tmp/tidal_poc/windows_inbound --files 3 --rows 1000

    # a ready-to-process batch (what NiFi / load_to_hdfs.sh produce): <out>/<batch_id>/*.csv + _MANIFEST
    python sample_data/generate_csvs.py --out /tmp/tidal_poc/landing --batch-id 20261130T0100 --manifest
"""
import argparse
import csv
import os
import random
from datetime import datetime, timedelta

HEADER = ["txn_id", "account_id", "txn_ts", "amount", "currency", "merchant", "status"]
CURRENCIES = ["USD", "EUR", "GBP", "CAD"]
STATUSES = ["APPROVED", "DECLINED", "PENDING", "REVERSED"]
MERCHANTS = ["Acme Corp", "Globex", "Initech", "Umbrella", "Hooli", "Stark Industries", ""]


def good_row(rng, seq, base_ts):
    return [
        f"TXN{seq:08d}",
        f"ACC{rng.randint(0, 999999):06d}",
        (base_ts + timedelta(seconds=rng.randint(0, 86400))).strftime("%Y-%m-%d %H:%M:%S"),
        f"{rng.uniform(-500, 25000):.2f}",
        rng.choice(CURRENCIES),
        rng.choice(MERCHANTS),
        rng.choice(STATUSES),
    ]


def corrupt(rng, row):
    """Each corruption maps to one rule in spark/schemas/sample_schema.json."""
    kind = rng.choice(["null_key", "bad_amount", "bad_ts", "bad_currency", "range", "pattern", "short_row"])
    row = list(row)
    if kind == "null_key":
        row[0] = ""
    elif kind == "bad_amount":
        row[3] = "12,34.x"
    elif kind == "bad_ts":
        row[2] = "31/13/2026 25:61"
    elif kind == "bad_currency":
        row[4] = "XYZ"
    elif kind == "range":
        row[3] = "99999999.00"
    elif kind == "pattern":
        row[1] = "ACCOUNT-1"
    elif kind == "short_row":
        row = row[:3]
    return row


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", required=True)
    p.add_argument("--files", type=int, default=3)
    p.add_argument("--rows", type=int, default=1000, help="rows per file")
    p.add_argument("--bad-pct", type=float, default=5.0)
    p.add_argument("--dup-pct", type=float, default=1.0, help="rows that repeat an earlier txn_id")
    p.add_argument("--batch-id", help="write into <out>/<batch-id>/")
    p.add_argument("--manifest", action="store_true", help="write _MANIFEST (marks the batch ready)")
    p.add_argument("--first-id", type=int, default=1,
                   help="first txn_id number; reuse a range to simulate a re-delivered batch")
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()

    rng = random.Random(args.seed)
    out_dir = os.path.join(args.out, args.batch_id) if args.batch_id else args.out
    os.makedirs(out_dir, exist_ok=True)
    base_ts = datetime(2026, 11, 30)
    seq, emitted, names = args.first_id - 1, [], []

    for i in range(args.files):
        name = f"transactions_{base_ts:%Y%m%d}_{i:03d}.csv"
        with open(os.path.join(out_dir, name), "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(HEADER)
            for _ in range(args.rows):
                if emitted and rng.random() * 100 < args.dup_pct:
                    w.writerow(rng.choice(emitted))
                    continue
                seq += 1
                row = good_row(rng, seq, base_ts)
                if rng.random() * 100 < args.bad_pct:
                    row = corrupt(rng, row)
                else:
                    emitted.append(row)
                w.writerow(row)
        names.append(name)

    if args.manifest:
        with open(os.path.join(out_dir, "_MANIFEST"), "w") as fh:
            fh.write("\n".join(names) + "\n")
    print(f"Wrote {len(names)} file(s) x {args.rows} rows to {out_dir}")


if __name__ == "__main__":
    main()
