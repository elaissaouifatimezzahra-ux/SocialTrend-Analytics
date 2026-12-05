"""Bounded infrastructure acceptance job. Synthetic inputs, no business ingestion."""

import argparse
import json
from pathlib import Path
import re
import sys
import time

from pyspark.sql import SparkSession, functions as F, types as T


SCHEMA = T.StructType([
    T.StructField("id", T.IntegerType(), False),
    T.StructField("category", T.StringType(), False),
    T.StructField("value", T.IntegerType(), False),
])
ROWS = [(1, "alpha", 2), (1, "alpha", 2), (2, "beta", 3), (3, "alpha", 5)]


def python_worker(_):
    import os
    import sys
    import time
    time.sleep(0.3)
    return {"version": sys.version.split()[0], "pid": os.getpid()}


def validate_runtime(spark):
    jvm = spark.sparkContext._jvm
    temporary_options = next(line.split()[3].split(",") for line in Path("/proc/mounts").read_text().splitlines()
                             if line.split()[1] == "/tmp")
    assert "noexec" not in temporary_options, "Private /tmp must permit pinned Snappy JNI loading"
    assert {"nosuid", "nodev"} <= set(temporary_options), temporary_options
    versions = {"spark": spark.version, "pyspark": __import__("pyspark").__version__,
                "tmp_mount_options": temporary_options,
                "python_driver": sys.version.split()[0],
                "java": jvm.java.lang.System.getProperty("java.runtime.version"),
                "scala": jvm.scala.util.Properties.versionNumberString(),
                "master": spark.sparkContext.master,
                "python_workers": spark.sparkContext.parallelize([0, 1], 2).map(python_worker).collect()}
    assert versions["spark"] == versions["pyspark"] == "3.5.10", versions
    assert versions["python_driver"] == "3.11.18", versions
    assert all(worker["version"] == "3.11.18" for worker in versions["python_workers"]), versions
    assert versions["java"].startswith("17.0.21.1+2"), versions
    assert versions["scala"] == "2.12.18" and versions["master"] == "local[2]", versions
    assert spark.sparkContext.defaultParallelism == 2
    return versions


def dataframe_checks(spark):
    frame = spark.createDataFrame(ROWS, SCHEMA)
    assert frame.count() == 4
    unique = frame.dropDuplicates(["id", "category", "value"]).cache()
    assert unique.count() == 3
    assert sorted(row.id for row in unique.filter("value >= 3").collect()) == [2, 3]
    unique.createOrReplaceTempView("technical_posts")
    result = spark.sql("SELECT category, SUM(value) AS total FROM technical_posts GROUP BY category")
    totals = {row.category: row.total for row in result.collect()}
    assert totals == {"alpha": 7, "beta": 3}, totals
    spark.sparkContext.setJobGroup("technical-aggregate-results", "Synthetic results: alpha=7; beta=3")
    assert result.count() == 2
    return unique, {"input_rows": 4, "deduplicated_rows": 3, "totals": totals,
                    "schema": unique.schema.jsonValue()}


def hdfs_checks(spark, frame, run_id):
    jvm = spark.sparkContext._jvm
    filesystem = jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    expected = {"/socialtrend": "750", "/socialtrend/bronze/posts": "750",
                "/socialtrend/silver/cleaned_posts": "750", "/socialtrend/silver/enriched_posts": "750",
                "/socialtrend/gold/trends": "750", "/socialtrend/gold/hashtags": "750",
                "/socialtrend/gold/sentiments": "750", "/socialtrend/gold/topics": "750",
                "/socialtrend/checkpoints": "700", "/socialtrend/rejected": "700"}
    def permissions():
        values = {}
        for path, mode in expected.items():
            status = filesystem.getFileStatus(jvm.org.apache.hadoop.fs.Path(path))
            actual = format(status.getPermission().toShort(), "o")
            assert status.getOwner() == "hadoop" and actual == mode, (path, actual)
            values[path] = actual
        return values
    before = permissions()
    path = f"hdfs://namenode:9000/socialtrend/checkpoints/technical-spark-2-3/{run_id}/parquet"
    frame.write.mode("error").parquet(path)
    restored = spark.read.parquet(path)
    assert restored.schema.simpleString() == frame.schema.simpleString()
    # Parquet readers make fields nullable; compare full field types and values explicitly.
    assert [(field.name, field.dataType) for field in restored.schema] == [(field.name, field.dataType) for field in frame.schema]
    assert sorted(tuple(row) for row in restored.collect()) == sorted(tuple(row) for row in frame.collect())
    assert permissions() == before
    native_hadoop = jvm.org.apache.hadoop.util.NativeCodeLoader.isNativeCodeLoaded()
    assert not native_hadoop, "Unexpected native Hadoop client requires qualification"
    return {"path": path, "rows": restored.count(), "schema": restored.schema.jsonValue(),
            "permissions": before, "native_hadoop_loaded": native_hadoop}


def kafka_checks(spark, arguments):
    base = Path("/work/checkpoints") / arguments.run_id
    checkpoint = base / "checkpoint"
    output = base / "parquet-output"
    if arguments.mode == "kafka-initial":
        assert not checkpoint.exists(), "Use a fresh run ID for initial streaming validation"
    else:
        assert (checkpoint / "offsets").is_dir(), "Existing checkpoint required for resume"
    stream = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
              .option("subscribe", "socialtrend.test.spark23")
              .option("startingOffsets", arguments.starting_offsets)
              .option("maxOffsetsPerTrigger", 20).option("failOnDataLoss", "true")
              .option("kafka.max.partition.fetch.bytes", 1048576)
              .option("kafka.fetch.max.bytes", 2097152).load())
    schema = T.StructType([T.StructField("run_id", T.StringType()), T.StructField("id", T.IntegerType())])
    selected = (stream.select(F.from_json(F.col("value").cast("string"), schema).alias("record"))
                .select("record.*").filter(F.col("run_id") == arguments.run_id))
    query = (selected.writeStream.format("parquet").outputMode("append")
             .option("checkpointLocation", str(checkpoint)).option("path", str(output))
             .trigger(availableNow=True).start())
    try:
        assert query.awaitTermination(90), "Bounded streaming query timed out"
        assert query.exception() is None and not query.isActive
        progress = query.recentProgress
    finally:
        query.stop()
    rows = spark.read.parquet(str(output)).collect()
    expected_ids = [0, 1, 2] if arguments.mode == "kafka-initial" else [0, 1, 2, 3]
    assert sorted(row.id for row in rows) == expected_ids, rows
    assert all(row.run_id == arguments.run_id for row in rows)
    return {"checkpoint": str(checkpoint), "output": str(output), "ids": expected_ids,
            "progress": progress, "query_stopped": not query.isActive}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["basic", "hdfs", "kafka-initial", "kafka-resume", "combined"])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--hold-seconds", type=int, default=0, choices=range(181))
    parser.add_argument("--starting-offsets", default="earliest")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9-]{1,40}", args.run_id):
        parser.error("Invalid technical run ID")
    destination = Path("/work/results") / f"{args.run_id}-{args.mode}.json"
    assert not destination.exists(), "Existing proof must not be overwritten"
    builder = SparkSession.builder.appName(f"SocialTrend technical {args.mode}")
    if args.mode not in ("hdfs", "combined"):
        builder = builder.config("spark.hadoop.fs.defaultFS", "file:///")
    spark = builder.getOrCreate()
    try:
        result = {"mode": args.mode, "run_id": args.run_id, "versions": validate_runtime(spark)}
        frame, result["dataframe"] = dataframe_checks(spark)
        if args.mode in ("hdfs", "combined"):
            result["hdfs"] = hdfs_checks(spark, frame, args.run_id)
        if args.mode.startswith("kafka-"):
            result["kafka"] = kafka_checks(spark, args)
        if args.mode == "combined":
            result["kafka_admin_version"] = spark.sparkContext._jvm.org.apache.kafka.common.utils.AppInfoParser.getVersion()
            assert result["kafka_admin_version"] == "3.4.1"
            client = spark.sparkContext._jvm.java.util.Properties()
            client.setProperty("bootstrap.servers", "kafka:9092")
            admin = spark.sparkContext._jvm.org.apache.kafka.clients.admin.AdminClient.create(client)
            try:
                result["kafka_cluster_id"] = admin.describeCluster().clusterId().get(10, spark.sparkContext._jvm.java.util.concurrent.TimeUnit.SECONDS)
            finally:
                admin.close()
        result["status"] = "PASS"
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(result, indent=2) + "\n")
        print("SOCIALTREND_RESULT " + json.dumps(result), flush=True)
        if args.hold_seconds:
            print(f"Spark UI observation window: {args.hold_seconds}s; aggregates alpha=7, beta=3", flush=True)
            time.sleep(args.hold_seconds)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
