"""
Step 5 (modernized): validate + transform landed CSV batches and load them into SQL Server.

Batch contract, shared by NiFi (Scenario 1) and edge_node/scripts/load_to_hdfs.sh (Scenario 2):

    <landing-path>/<batch_id>/*.csv
    <landing-path>/<batch_id>/_MANIFEST      <- written last; a batch is only read once this exists

Per batch the job:
  1. reads every CSV as strings with an explicit column list (malformed rows -> _corrupt_record)
  2. applies the rules in --schema-file (not-null, type, regex, allowed values, range, dedupe on business key)
  3. writes rejected rows (raw values + reject_reason) to <quarantine-path>/<load_run_id>/<batch_id>/ as Parquet
  4. transforms valid rows and loads them into SQL Server:
       merge  -> overwrite staging table, then MERGE into target (idempotent re-runs)
       append -> plain JDBC append into target
  5. inserts one row into the audit table (read by the Airflow SQLCheckOperator)
  6. moves the batch directory to <archive-path>/

Prints a single "ETL_SUMMARY {json}" line at the end so the counts are visible in the CDE job log.
"""
import argparse
import json
import os
import re
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

MANIFEST = "_MANIFEST"
CORRUPT_COL = "_corrupt_record"
MSSQL_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--landing-path", required=True)
    p.add_argument("--archive-path", required=True)
    p.add_argument("--quarantine-path", required=True)
    p.add_argument("--schema-file", required=True, help="JSON column/rule definition, e.g. /app/mount/sample_schema.json")
    p.add_argument("--load-run-id", required=True, help="Orchestrator run id (Airflow {{ run_id }}); stamped on every row")
    p.add_argument("--batch-id", help="Only process this batch (default: every ready batch)")
    p.add_argument("--jdbc-url", help="e.g. jdbc:sqlserver://host:1433;databaseName=poc;encrypt=true;trustServerCertificate=true")
    p.add_argument("--target-table", default="dbo.transactions")
    p.add_argument("--staging-table", default="dbo.stg_transactions")
    p.add_argument("--audit-table", default="dbo.etl_batch_audit")
    p.add_argument("--mode", choices=["merge", "append"], default="merge")
    p.add_argument("--secret-dir",
                   help="Directory holding 'username' and 'password' files (CDE workload credential mount). "
                        "Falls back to MSSQL_USER / MSSQL_PASSWORD env vars.")
    p.add_argument("--max-reject-pct", type=float, default=20.0,
                   help="Fail the batch (before loading) if more than this %% of rows are rejected")
    p.add_argument("--dry-run", action="store_true",
                   help="Validate + transform only: skip SQL Server writes and archiving (quarantine is still written)")
    args = p.parse_args(argv)
    if not args.dry_run and not args.jdbc_url:
        p.error("--jdbc-url is required unless --dry-run is set")
    return args


# --------------------------------------------------------------------------- filesystem helpers (HDFS/Ozone/local)

def _path(spark, *parts):
    return spark.sparkContext._jvm.org.apache.hadoop.fs.Path(*parts)


def _fs(spark, path):
    return path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def ready_batches(spark, landing, only=None):
    root = _path(spark, landing)
    fs = _fs(spark, root)
    if not fs.exists(root):
        return []
    batches = []
    for status in fs.listStatus(root):
        if not status.isDirectory():
            continue
        name = status.getPath().getName()
        if only and name != only:
            continue
        if fs.exists(_path(spark, status.getPath(), MANIFEST)):
            batches.append((name, status.getPath().toString()))
    return sorted(batches)


def archive_batch(spark, batch_path, archive_root, batch_id):
    src = _path(spark, batch_path)
    fs = _fs(spark, src)
    dst_root = _path(spark, archive_root)
    fs.mkdirs(dst_root)
    dst = _path(spark, dst_root, batch_id)
    if fs.exists(dst):  # re-delivered batch id: keep both copies
        dst = _path(spark, dst_root, f"{batch_id}_{int(time.time())}")
    if not fs.rename(src, dst):
        raise RuntimeError(f"Could not archive {batch_path} -> {dst}")
    return dst.toString()


def safe_name(value):
    """Airflow run ids contain ':' and '+', which are illegal in HDFS path components."""
    return re.sub(r"[^A-Za-z0-9_.-]", "_", value)


# --------------------------------------------------------------------------- read / validate / transform

def read_batch(spark, schema_cfg, batch_path):
    fields = [StructField(c["name"], StringType(), True) for c in schema_cfg["columns"]]
    fields.append(StructField(CORRUPT_COL, StringType(), True))
    return (spark.read
            .options(**schema_cfg.get("csv_options", {}))
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", CORRUPT_COL)
            .schema(StructType(fields))
            .csv(f"{batch_path}/*.csv")
            .withColumn("source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)))


def typed_column(col_cfg):
    """Raw string column -> typed column. Returns NULL when the value can't be converted (ANSI mode is off)."""
    raw = F.trim(F.col(col_cfg["name"]))
    typ = col_cfg["type"]
    if typ == "timestamp":
        return F.to_timestamp(raw, col_cfg.get("format", "yyyy-MM-dd HH:mm:ss"))
    if typ == "date":
        return F.to_date(raw, col_cfg.get("format", "yyyy-MM-dd"))
    if typ == "string":
        value = F.when(raw != "", raw)
        return F.upper(value) if "allowed" in col_cfg else value
    return raw.cast(typ)


def score(df, schema_cfg):
    """Adds reject_reason ('' = valid). Reasons are ';'-joined so one row can carry several."""
    checks = [F.when(F.col(CORRUPT_COL).isNotNull(), F.lit("malformed_row"))]
    for c in schema_cfg["columns"]:
        name = c["name"]
        raw = F.trim(F.col(name))
        blank = raw.isNull() | (raw == "")
        typed = typed_column(c)
        if not c.get("nullable", True):
            checks.append(F.when(blank, F.lit(f"{name}:null")))
        checks.append(F.when(~blank & typed.isNull(), F.lit(f"{name}:bad_{c['type']}")))
        if "regex" in c:
            checks.append(F.when(~blank & ~raw.rlike(c["regex"]), F.lit(f"{name}:pattern")))
        if "allowed" in c:
            checks.append(F.when(~blank & ~F.upper(raw).isin(c["allowed"]), F.lit(f"{name}:not_allowed")))
        if "min" in c:
            checks.append(F.when(typed < F.lit(c["min"]), F.lit(f"{name}:below_min")))
        if "max" in c:
            checks.append(F.when(typed > F.lit(c["max"]), F.lit(f"{name}:above_max")))
    scored = df.withColumn("reject_reason", F.concat_ws(";", *checks))

    # In-batch duplicates on the business key: first occurrence wins, the rest are rejected.
    # Cross-batch duplicates are handled by the MERGE in SQL Server.
    key = [F.trim(F.col(k)) for k in schema_cfg["business_key"]]
    w = Window.partitionBy(F.col("reject_reason") == "", *key).orderBy("source_file")
    return (scored
            .withColumn("_rn", F.row_number().over(w))
            .withColumn("reject_reason",
                        F.when((F.col("reject_reason") == "") & (F.col("_rn") > 1), F.lit("duplicate_key"))
                         .otherwise(F.col("reject_reason")))
            .drop("_rn"))


def transform(valid_raw, schema_cfg, batch_id, load_run_id):
    """Example business transformations for the sample dataset - replace with the customer's logic (TBD-SCHEMA)."""
    typed = valid_raw.select(*[typed_column(c).alias(c["name"]) for c in schema_cfg["columns"]], "source_file")
    return (typed
            .withColumn("txn_date", F.to_date("txn_ts"))
            .withColumn("is_large_txn", F.abs(F.col("amount")) >= F.lit(10000))
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn("load_run_id", F.lit(load_run_id))
            .withColumn("loaded_at", F.current_timestamp()))


# --------------------------------------------------------------------------- SQL Server

def jdbc_properties(args):
    user = os.environ.get("MSSQL_USER")
    password = os.environ.get("MSSQL_PASSWORD")
    if args.secret_dir:
        with open(os.path.join(args.secret_dir, "username")) as fh:
            user = fh.read().strip()
        with open(os.path.join(args.secret_dir, "password")) as fh:
            password = fh.read().strip()
    if not user or not password:
        raise SystemExit("SQL Server credentials not found (use --secret-dir or MSSQL_USER/MSSQL_PASSWORD)")
    return {"user": user, "password": password, "driver": MSSQL_DRIVER}


def _connect(spark, url, props):
    jvm = spark.sparkContext._jvm
    jprops = jvm.java.util.Properties()
    for k, v in props.items():
        jprops.setProperty(k, v)
    # Instantiate the driver directly: DriverManager can't see jars added via --jars/--packages from py4j.
    return jvm.com.microsoft.sqlserver.jdbc.SQLServerDriver().connect(url, jprops)


def merge_sql(target, staging, columns, business_key):
    on = " AND ".join(f"t.[{k}] = s.[{k}]" for k in business_key)
    updates = ", ".join(f"t.[{c}] = s.[{c}]" for c in columns if c not in business_key)
    cols = ", ".join(f"[{c}]" for c in columns)
    vals = ", ".join(f"s.[{c}]" for c in columns)
    return (f"MERGE {target} AS t USING {staging} AS s ON {on} "
            f"WHEN MATCHED THEN UPDATE SET {updates} "
            f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals});")


def load_to_mssql(spark, args, props, df, schema_cfg, audit):
    writer = df.write.option("batchsize", "10000")
    if args.mode == "append":
        writer.mode("append").jdbc(args.jdbc_url, args.target_table, properties=props)
    else:
        # truncate=true keeps the staging DDL from sql/ddl.sql instead of letting Spark recreate it
        writer.mode("overwrite").option("truncate", "true").jdbc(args.jdbc_url, args.staging_table, properties=props)

    conn = _connect(spark, args.jdbc_url, props)
    try:
        conn.setAutoCommit(False)
        if args.mode == "merge":
            conn.createStatement().execute(
                merge_sql(args.target_table, args.staging_table, df.columns, schema_cfg["business_key"]))
        # Reconcile before committing: every valid row of this batch must now be in the target.
        check = conn.prepareStatement(f"SELECT COUNT(*) FROM {args.target_table} WHERE load_run_id = ? AND batch_id = ?")
        check.setString(1, audit["load_run_id"])
        check.setString(2, audit["batch_id"])
        rs = check.executeQuery()
        rs.next()
        if rs.getLong(1) != audit["rows_valid"]:
            raise RuntimeError(f"Batch {audit['batch_id']}: {rs.getLong(1)} rows in {args.target_table} "
                               f"after load, expected {audit['rows_valid']}; rolled back")
        stmt = conn.prepareStatement(
            f"INSERT INTO {args.audit_table} (load_run_id, batch_id, rows_in, rows_valid, rows_rejected, loaded_at) "
            f"VALUES (?, ?, ?, ?, ?, SYSUTCDATETIME())")
        stmt.setString(1, audit["load_run_id"])
        stmt.setString(2, audit["batch_id"])
        stmt.setLong(3, audit["rows_in"])
        stmt.setLong(4, audit["rows_valid"])
        stmt.setLong(5, audit["rows_rejected"])
        stmt.executeUpdate()
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# --------------------------------------------------------------------------- driver

def process_batch(spark, args, props, schema_cfg, batch_id, batch_path):
    scored = score(read_batch(spark, schema_cfg, batch_path), schema_cfg).cache()
    rows_in = scored.count()
    valid_raw = scored.filter(F.col("reject_reason") == "")
    rejected = scored.filter(F.col("reject_reason") != "")
    rows_rejected = rejected.count()
    rows_valid = rows_in - rows_rejected
    result = {"batch_id": batch_id, "load_run_id": args.load_run_id,
              "rows_in": rows_in, "rows_valid": rows_valid, "rows_rejected": rows_rejected}

    if rows_rejected:
        rejected.write.mode("overwrite").parquet(
            f"{args.quarantine_path}/{safe_name(args.load_run_id)}/{batch_id}")

    reject_pct = 100.0 * rows_rejected / rows_in if rows_in else 0.0
    if reject_pct > args.max_reject_pct:
        raise RuntimeError(f"Batch {batch_id}: {reject_pct:.1f}% rejected > --max-reject-pct {args.max_reject_pct}; "
                           f"nothing loaded, see quarantine")

    output = transform(valid_raw, schema_cfg, batch_id, args.load_run_id)
    if args.dry_run:
        output.show(10, truncate=False)
        rejected.select("source_file", "reject_reason", *[c["name"] for c in schema_cfg["columns"]]) \
                .show(20, truncate=False)
    else:
        load_to_mssql(spark, args, props, output, schema_cfg, result)
        result["archived_to"] = archive_batch(spark, batch_path, args.archive_path, batch_id)
    scored.unpersist()
    return result


def main(argv=None):
    args = parse_args(argv)
    with open(args.schema_file) as fh:
        schema_cfg = json.load(fh)

    spark = SparkSession.builder.appName("tidal-poc-step5-validate-transform-load").getOrCreate()
    # Bad values must become NULL (and be rejected) rather than fail the whole job.
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

    props = None if args.dry_run else jdbc_properties(args)
    batches = ready_batches(spark, args.landing_path, args.batch_id)
    print(f"Found {len(batches)} ready batch(es) under {args.landing_path}: {[b for b, _ in batches]}")

    summary = {"load_run_id": args.load_run_id, "dry_run": args.dry_run, "batches": []}
    for batch_id, batch_path in batches:
        summary["batches"].append(process_batch(spark, args, props, schema_cfg, batch_id, batch_path))
    print("ETL_SUMMARY " + json.dumps(summary))
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
