#!/usr/bin/env python3
"""Verify Iceberg WAP behavior on the Nessie catalog before implementing gold.

Run inside the Spark container:

    sudo docker compose exec -T spark-kafka-to-iceberg \
      /opt/spark/bin/spark-submit --master 'local[2]' \
      /opt/spark-apps/streaming/wap_compat_check.py

The script creates a throwaway table, exercises branch writes, audit reads,
fast-forward, rollback, branch cleanup, and snapshot expiry, then drops it.
"""

import os
import sys
import uuid
from decimal import Decimal

from pyspark.sql import SparkSession


CATALOG = os.getenv("ICEBERG_CATALOG", "nessie")
NAMESPACE = os.getenv("WAP_TEST_NAMESPACE", "streaming")
RUN_ID = uuid.uuid4().hex[:10]
TABLE = f"wap_compat_{RUN_ID}"
FULL_TABLE = f"{CATALOG}.{NAMESPACE}.{TABLE}"
PROC_TABLE = f"{NAMESPACE}.{TABLE}"
BRANCH = f"audit_{RUN_ID}"
FAIL_BRANCH = f"audit_fail_{RUN_ID}"
KEEP_TABLE = os.getenv("WAP_TEST_KEEP_TABLE", "false").lower() == "true"

checks_passed = 0


class CheckFailure(AssertionError):
    pass


def require(condition, name, detail=""):
    global checks_passed
    if condition:
        checks_passed += 1
        print(f"PASS: {name}")
        return
    message = name if not detail else f"{name}: {detail}"
    print(f"FAIL: {message}")
    raise CheckFailure(message)


def build_spark():
    bucket = os.getenv("S3_BUCKET", "warehouse")
    endpoint = os.getenv("S3_ENDPOINT", "http://minio:9000")
    nessie_uri = os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")

    return (
        SparkSession.builder.appName(f"wap-compat-{RUN_ID}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.defaultCatalog", CATALOG)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
        )
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            "spark.sql.catalog.nessie.catalog-impl",
            "org.apache.iceberg.nessie.NessieCatalog",
        )
        .config("spark.sql.catalog.nessie.uri", nessie_uri)
        .config("spark.sql.catalog.nessie.ref", os.getenv("NESSIE_REF", "main"))
        .config("spark.sql.catalog.nessie.warehouse", f"s3://{bucket}/")
        .config("spark.sql.catalog.nessie.s3.endpoint", endpoint)
        .config("spark.sql.catalog.nessie.s3.path-style-access", "true")
        .config(
            "spark.sql.catalog.nessie.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.sources.partitionOverwriteMode", "static")
        .getOrCreate()
    )


def clear_wap_branch(spark):
    try:
        spark.conf.unset("spark.wap.branch")
    except Exception:
        try:
            spark.sql("RESET spark.wap.branch")
        except Exception:
            pass


def ref_snapshot(spark, name, required=True):
    rows = spark.sql(
        f"SELECT snapshot_id FROM {FULL_TABLE}.refs WHERE name = '{name}'"
    ).collect()
    if not rows:
        if required:
            raise CheckFailure(f"reference '{name}' does not exist")
        return None
    return rows[0][0]


def stats_at_version(spark, version):
    row = spark.sql(
        f"""
        SELECT COUNT(*) AS row_count, COALESCE(SUM(amount), 0) AS total_amount
        FROM {FULL_TABLE} VERSION AS OF {version}
        """
    ).first()
    return int(row["row_count"]), row["total_amount"]


def stats_at_main(spark):
    return stats_at_version(spark, ref_snapshot(spark, "main"))


def stats_at_branch(spark, branch):
    return stats_at_version(spark, f"'{branch}'")


def branch_count(spark, branch):
    return spark.sql(
        f"SELECT COUNT(*) FROM {FULL_TABLE}.refs WHERE name = '{branch}'"
    ).first()[0]


def drop_branch(spark, branch):
    try:
        spark.sql(f"ALTER TABLE {FULL_TABLE} DROP BRANCH {branch}")
    except Exception as exc:
        print(f"INFO: could not drop branch {branch}: {exc}")


def expire_snapshots(spark):
    older_than = spark.sql(
        "SELECT date_format(current_timestamp() + INTERVAL 1 DAYS, 'yyyy-MM-dd HH:mm:ss')"
    ).first()[0]
    spark.sql(
        f"""
        CALL {CATALOG}.system.expire_snapshots(
            table => '{PROC_TABLE}',
            older_than => TIMESTAMP '{older_than}',
            retain_last => 1
        )
        """
    )


def fast_forward(spark, branch):
    try:
        spark.sql(
            f"CALL {CATALOG}.system.fast_forward('{PROC_TABLE}', 'main', '{branch}')"
        )
    except Exception:
        spark.sql(
            f"CALL {CATALOG}.system.fast_forward('{FULL_TABLE}', 'main', '{branch}')"
        )


def create_table(spark):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}")
    spark.sql(
        f"""
        CREATE TABLE {FULL_TABLE} (
            id INT,
            event_date DATE,
            amount DECIMAL(10, 2)
        )
        USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES (
            'format-version' = '2',
            'gc.enabled' = 'true',
            'write.wap.enabled' = 'true',
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )
    spark.sql(
        f"""
        INSERT INTO {FULL_TABLE} VALUES
            (1, DATE '2026-01-01', CAST(10.00 AS DECIMAL(10, 2))),
            (2, DATE '2026-01-01', CAST(20.00 AS DECIMAL(10, 2))),
            (3, DATE '2026-01-02', CAST(30.00 AS DECIMAL(10, 2)))
        """
    )


def run_checks(spark):
    create_table(spark)

    wap_property = spark.sql(
        f"SHOW TBLPROPERTIES {FULL_TABLE} ('write.wap.enabled')"
    ).first()
    gc_property = spark.sql(
        f"SHOW TBLPROPERTIES {FULL_TABLE} ('gc.enabled')"
    ).first()
    require(
        wap_property is not None and wap_property["value"] == "true",
        "write.wap.enabled is true",
    )
    require(
        gc_property is not None and gc_property["value"] == "true",
        "gc.enabled is true",
    )

    main_before = ref_snapshot(spark, "main")
    main_stats_before = stats_at_main(spark)
    require(
        main_stats_before == (3, Decimal("60.00")),
        "baseline main contains 3 rows totalling 60.00",
        f"got {main_stats_before}",
    )

    spark.sql(f"ALTER TABLE {FULL_TABLE} CREATE BRANCH {BRANCH} RETAIN 1 DAYS")
    require(branch_count(spark, BRANCH) == 1, "audit branch was created")

    branch_snapshot_before = ref_snapshot(spark, BRANCH)
    try:
        spark.conf.set("spark.wap.branch", BRANCH)
        spark.sql(
            f"""
            INSERT OVERWRITE {FULL_TABLE} VALUES
                (10, DATE '2026-02-01', CAST(40.00 AS DECIMAL(10, 2))),
                (11, DATE '2026-02-01', CAST(59.00 AS DECIMAL(10, 2)))
            """
        )
    finally:
        clear_wap_branch(spark)

    require(
        ref_snapshot(spark, "main") == main_before,
        "branch write did not move main",
    )
    main_stats_after_branch = stats_at_main(spark)
    require(
        main_stats_after_branch == (3, Decimal("60.00")),
        "main still has the baseline rows after branch write",
        f"got {main_stats_after_branch}",
    )
    branch_stats = stats_at_branch(spark, BRANCH)
    require(
        branch_stats == (2, Decimal("99.00")),
        "branch contains the overwritten rows",
        f"got {branch_stats}",
    )
    require(
        ref_snapshot(spark, BRANCH) != branch_snapshot_before,
        "branch write created a new branch snapshot",
    )

    expire_snapshots(spark)
    require(
        branch_count(spark, BRANCH) == 1,
        "snapshot expiry kept the open audit branch",
    )
    require(
        stats_at_branch(spark, BRANCH) == (2, Decimal("99.00")),
        "audit branch is readable after snapshot expiry",
    )
    require(
        ref_snapshot(spark, "main") == main_before,
        "snapshot expiry did not move main",
    )

    fast_forward(spark, BRANCH)
    main_after = ref_snapshot(spark, "main")
    branch_after = ref_snapshot(spark, BRANCH)
    require(
        main_after == branch_after,
        "fast_forward moved main to the audit branch head",
        f"main={main_after}, branch={branch_after}",
    )
    main_stats_after = stats_at_main(spark)
    require(
        main_stats_after == (2, Decimal("99.00")),
        "main contains the published rows",
        f"got {main_stats_after}",
    )

    drop_branch(spark, BRANCH)
    require(
        branch_count(spark, BRANCH) == 0,
        "published audit branch was dropped",
    )
    require(
        stats_at_main(spark) == (2, Decimal("99.00")),
        "main remains readable after branch drop",
    )

    expire_snapshots(spark)
    require(
        stats_at_main(spark) == (2, Decimal("99.00")),
        "main remains readable after post-publish snapshot expiry",
    )

    fail_main_before = ref_snapshot(spark, "main")
    spark.sql(f"ALTER TABLE {FULL_TABLE} CREATE BRANCH {FAIL_BRANCH} RETAIN 1 DAYS")
    try:
        spark.conf.set("spark.wap.branch", FAIL_BRANCH)
        spark.sql(
            f"""
            INSERT OVERWRITE {FULL_TABLE} VALUES
                (20, DATE '2026-03-01', CAST(-1.00 AS DECIMAL(10, 2)))
            """
        )
    finally:
        clear_wap_branch(spark)

    negative_rows = spark.sql(
        f"SELECT COUNT(*) FROM {FULL_TABLE} VERSION AS OF '{FAIL_BRANCH}' WHERE amount < 0"
    ).first()[0]
    require(negative_rows == 1, "failed-audit branch contains the bad row")
    require(
        ref_snapshot(spark, "main") == fail_main_before,
        "failed audit did not change main",
    )
    require(
        stats_at_main(spark) == (2, Decimal("99.00")),
        "main still contains the last published rows after failed audit",
    )

    drop_branch(spark, FAIL_BRANCH)
    require(
        branch_count(spark, FAIL_BRANCH) == 0,
        "failed-audit branch was dropped",
    )

    remaining_branches = spark.sql(
        f"SELECT COUNT(*) FROM {FULL_TABLE}.refs WHERE name LIKE 'audit_%'"
    ).first()[0]
    require(remaining_branches == 0, "no audit branches remain")


def main():
    spark = None
    try:
        spark = build_spark()
        spark.sparkContext.setLogLevel("WARN")
        print(f"Running WAP compatibility checks on {FULL_TABLE}")
        run_checks(spark)
        print(f"RESULT: PASS ({checks_passed} checks)")
        return 0
    except Exception as exc:
        print(f"RESULT: FAIL ({checks_passed} checks passed)")
        print(f"ERROR: {exc}")
        return 1
    finally:
        if spark is not None:
            try:
                clear_wap_branch(spark)
                if spark.catalog.tableExists(FULL_TABLE):
                    if KEEP_TABLE:
                        print(f"INFO: keeping test table {FULL_TABLE}")
                    else:
                        drop_branch(spark, BRANCH)
                        drop_branch(spark, FAIL_BRANCH)
                        spark.sql(f"DROP TABLE IF EXISTS {FULL_TABLE}")
                        print(f"INFO: dropped test table {FULL_TABLE}")
            except Exception as cleanup_exc:
                print(f"WARN: cleanup failed: {cleanup_exc}")
            finally:
                spark.stop()


if __name__ == "__main__":
    sys.exit(main())
