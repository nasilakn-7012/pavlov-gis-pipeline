import sys
import boto3
from datetime import datetime
from botocore.exceptions import ClientError
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType

# -----------------------------------------------------------------------
# Glue Setup
# -----------------------------------------------------------------------
job_start_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# -----------------------------------------------------------------------
# S3 Config
# -----------------------------------------------------------------------
bucket = "pavlov-gis-data-dev"
control_file_key = "bronze/control_file/pavlov_gis_dataloading_cntrl_file.csv"

# CHANGED: Use %Y%m%d_%H%M (hour + minute) for the filename.
#
# WHY:
#   Previously the filename used %Y%m%d_%H + '0000', which meant every run
#   within the same clock-hour resolved to the exact same S3 key, causing
#   hourly CDC runs to silently overwrite and merge into the same file.
#
#   %Y%m%d_%H%M gives a unique file per scheduled run (one per hour), is
#   human-readable, sorts chronologically, and guards against accidental
#   double-triggers within the same hour without the verbosity of seconds.
#
#   Examples:
#     address_evw_20260609_1400.csv   ← 14:00 run
#     address_evw_20260609_1500.csv   ← 15:00 run
#
# IMPORTANT: Job 2 (Redshift Load) reads the S3 path using the same
# timestamp from the control file. Both jobs MUST use the same format string
# or Job 2 will fail to find the file. Job 2 has been updated to match.
file_timestamp = datetime.strptime(job_start_time, '%Y-%m-%d %H:%M:%S').strftime('%Y%m%d_%H%M')
run_date = datetime.strptime(job_start_time, '%Y-%m-%d %H:%M:%S').strftime('%Y%m%d')

final_key = (
    f"bronze/address_files/{run_date}/"
    f"address_evw_{file_timestamp}.csv"
)

s3 = boto3.client("s3")

# -----------------------------------------------------------------------
# Step 1: Read Latest_Timestamp from Control File
# -----------------------------------------------------------------------
control_file_path = f"s3://{bucket}/{control_file_key}"
control_df = spark.read.option("header", "true").csv(control_file_path)

try:
    timestamp1_raw = control_df.select("Latest_Timestamp").first()[0]
    print(f"Retrieved Latest_Timestamp from control file: {timestamp1_raw}")
except Exception as e:
    raise Exception(f"Failed to read Latest_Timestamp from control file: {str(e)}")

# -----------------------------------------------------------------------
# Step 2: Read from SQL Server
#
# WHAT CHANGED AND WHY (from original):
#
# Original query ran 3 separate UNION legs, each doing:
#   - A full scan of Address_evw (outer)
#   - A full scan of Address_evw (inner subquery)
#   - A JOIN to MARKET_PRO_evw
#   - SELECT DISTINCT on millions of rows
# = 6 full table scans. On 2-3M rows over JDBC, this caused the 48-min timeout.
#
# Fix: Single SELECT using EXISTS with three OR conditions.
#   - SQL Server evaluates EXISTS with short-circuit — stops at first match per row.
#   - The qualifying-market subquery runs once per outer row, not as a UNION.
#   - SELECT DISTINCT removed — deduplication is handled in Spark (window function below).
#   - Outer Last_Update filter retained in main WHERE: only addresses that
#     themselves changed AND belong to a qualifying market/ZIP/city are pulled.
#     Confirmed by Nasila — this is the intended CDC behaviour.
#   - UPPER(LTRIM(RTRIM())) normalisation retained for PMAT safety.
#   - LEFT(Mkt, 9) <> 'noservice' guard retained from original Mkt leg.
# -----------------------------------------------------------------------
sql_query = f"""
    SELECT
        p.PavlovAddressID,
        p.BasePavlovAddressID,
        p.Address,
        p.Suite,
        p.City,
        p.State,
        p.ZIPCode,
        p.Plus4,
        p.ElementsID,
        p.ElementsRange,
        p.ElementsSuffix,
        p.ParsedPreDir,
        p.ParsedName,
        p.ParsedSuffix,
        p.ParsedPostDir,
        p.ParsedSuiteName,
        p.ParsedSuiteRange,
        p.Rooftop_Latitude,
        p.Rooftop_Longitude,
        p.GeoLevel,
        p.CensusKey,
        p.CountyName,
        p.PMAT,
        p.Mkt,
        p.PricingMarket,
        p.Section,
        p.FutureServiceable,
        p.Serviceable,
        p.LiveDate,
        p.MDU,
        p.rbdi,
        p.Last_Update
    FROM dbo.Address_evw p
    WHERE p.PMAT IS NOT NULL
      AND p.PMAT <> ''
      AND p.Last_Update >= '{timestamp1_raw}'
      AND UPPER(TRIM(p.Mkt)) <> 'OGDEN IL'
      AND (
          EXISTS (
              SELECT 1
              FROM dbo.Address_evw p1
              INNER JOIN dbo.MARKET_PRO_evw m ON m.[name] = p1.Mkt
              WHERE p1.FutureServiceable IN (305,310,311,340,341,360,361,4)
                AND UPPER(LTRIM(RTRIM(p1.PMAT))) = 'R'
                AND m.[type] = 2
                AND p1.Last_Update >= '{timestamp1_raw}'
                AND p1.Mkt = p.Mkt
                AND LEFT(p1.Mkt, 9) <> 'noservice'
                )
          OR EXISTS (
              SELECT 1
              FROM dbo.Address_evw p1
              INNER JOIN dbo.MARKET_PRO_evw m ON m.[name] = p1.Mkt
              WHERE p1.FutureServiceable IN (305,310,311,340,341,360,361,4)
                AND UPPER(LTRIM(RTRIM(p1.PMAT))) = 'R'
                AND m.[type] = 2
                AND p1.Last_Update >= '{timestamp1_raw}'
                AND p1.ZIPCode = p.ZIPCode
          )
          OR EXISTS (
              SELECT 1
              FROM dbo.Address_evw p1
              INNER JOIN dbo.MARKET_PRO_evw m ON m.[name] = p1.Mkt
              WHERE p1.FutureServiceable IN (305,310,311,340,341,360,361,4)
                AND UPPER(LTRIM(RTRIM(p1.PMAT))) = 'R'
                AND m.[type] = 2
                AND p1.Last_Update >= '{timestamp1_raw}'
                AND p1.City = p.City
                AND p1.State = p.State
          )
      )
"""

dyf = glueContext.create_dynamic_frame.from_options(
    connection_type="sqlserver",
    connection_options={
        "useConnectionProperties": "true",
        "dbtable": "dbo.Address_evw",
        "sampleQuery": sql_query,
        "connectionName": "pavlov-gis-sqlserver-conn-dev",
    }
)

# Cache immediately — before any action — so the JDBC query executes exactly once.
df_incremental = dyf.toDF()
df_incremental.cache()

record_count = df_incremental.count()
print(f"Incremental record count from SQL Server: {record_count}")

# -----------------------------------------------------------------------
# Step 3: Dedup on PavlovAddressID keeping latest Last_Update
# Handles duplicates introduced by the 3-path EXISTS logic (same address
# can match on Mkt, ZIPCode, and City+State simultaneously).
# -----------------------------------------------------------------------
if record_count == 0:
    print("No new or updated records found since last run.")
    print(f"Writing empty file to S3 so Job 2 has a valid path to read: {final_key}")

    # Write an empty CSV with headers so Job 2 doesn't error on a missing file.
    # Job 2 already has an isEmpty() guard and will exit cleanly on an empty file.
    empty_schema = dyf.schema()
    df_empty = spark.createDataFrame([], dyf.toDF().schema)
    for c in df_empty.columns:
        df_empty = df_empty.withColumn(c, col(c).cast("string"))

    temp_prefix = (
        f"bronze/address_files/"
        f"temp_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}/"
    )
    temp_path = f"s3://{bucket}/{temp_prefix}"

    df_empty.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(temp_path)

    response = s3.list_objects_v2(Bucket=bucket, Prefix=temp_prefix)
    csv_file = next(
        (o['Key'] for o in response.get('Contents', [])
         if "part-" in o['Key'] and o['Key'].endswith(".csv")),
        None
    )
    if csv_file:
        s3.copy_object(
            Bucket=bucket,
            CopySource={'Bucket': bucket, 'Key': csv_file},
            Key=final_key
        )
        s3.delete_objects(
            Bucket=bucket,
            Delete={'Objects': [{'Key': o['Key']} for o in response.get('Contents', [])]}
        )
    print(f"Empty file written: s3://{bucket}/{final_key}")

else:
    window_spec = Window.partitionBy("PavlovAddressID").orderBy(col("Last_Update").desc())

    df_deduped = df_incremental \
        .withColumn("rn", row_number().over(window_spec)) \
        .filter(col("rn") == 1) \
        .drop("rn")

    df_deduped.cache()
    dedup_count = df_deduped.count()
    print(f"Record count after dedup: {dedup_count}")

    df_incremental.unpersist()

    # -----------------------------------------------------------------------
    # Step 4: Write delta directly to S3 — no merge with existing file.
    #
    # WHAT CHANGED AND WHY:
    #   Previously Step 4 checked for an existing file at final_key and merged
    #   the new delta into it via unionByName + dedup. This meant every hourly
    #   run was silently growing and overwriting the same file — defeating the
    #   purpose of CDC and making bronze a moving target rather than an audit log.
    #
    #   Now: each run writes only the records changed in this window.
    #   Bronze = immutable delta files stacked per run. Redshift (Job 2) holds
    #   the merged truth via its DELETE+INSERT upsert. This is the correct
    #   pattern for a CDC pipeline.
    # -----------------------------------------------------------------------
    for c in df_deduped.columns:
        df_deduped = df_deduped.withColumn(c, col(c).cast("string"))

    temp_prefix = (
        f"bronze/address_files/"
        f"temp_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}/"
    )
    temp_path = f"s3://{bucket}/{temp_prefix}"
    print(f"Writing delta to temp: {temp_path}")

    # Clear any stale temp files from previous failed runs
    response = s3.list_objects_v2(Bucket=bucket, Prefix=temp_prefix)
    if 'Contents' in response:
        s3.delete_objects(
            Bucket=bucket,
            Delete={'Objects': [{'Key': o['Key']} for o in response['Contents']]}
        )

    df_deduped.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(temp_path)

    df_deduped.unpersist()

    # Locate the part file and copy to final path
    response = s3.list_objects_v2(Bucket=bucket, Prefix=temp_prefix)
    csv_file = next(
        (o['Key'] for o in response.get('Contents', [])
         if "part-" in o['Key'] and o['Key'].endswith(".csv")),
        None
    )
    if not csv_file:
        raise Exception("No CSV part file found in temp location.")

    s3.copy_object(
        Bucket=bucket,
        CopySource={'Bucket': bucket, 'Key': csv_file},
        Key=final_key
    )
    print(f"Delta file written: s3://{bucket}/{final_key}")

    # Cleanup temp
    s3.delete_objects(
        Bucket=bucket,
        Delete={'Objects': [{'Key': o['Key']} for o in response.get('Contents', [])]}
    )
    print("Temp files cleaned up.")

# -----------------------------------------------------------------------
# Step 5: Update Control File
# Always runs — regardless of whether new data was found.
# Shifts: job_start_time → TS1, old TS1 → TS2, old TS2 → TS3
#
# NOTE FOR JOB 2:
#   Job 2 reads Latest_Timestamp from this control file to reconstruct the
#   S3 path of the file Job 1 just wrote. The path is built as:
#     bronze/address_files/{YYYYMMDD}/address_evw_{YYYYMMDD_HHMM}.csv
#   where YYYYMMDD and HHMM are derived from Latest_Timestamp.
#   Both jobs use the same format (%Y%m%d_%H%M) — this must stay in sync.
# -----------------------------------------------------------------------
print("Updating control file...")

control_df = spark.read.option("header", "true").csv(control_file_path)
rows = control_df.collect()

if len(rows) == 0:
    raise Exception("Control file is empty — cannot update timestamps.")

old_ts1 = rows[0]["Latest_Timestamp"] or ""
old_ts2 = rows[0]["Previous_Timestamp"] or ""

print(f"Timestamps before update: TS1={old_ts1}, TS2={old_ts2}")

control_df.unpersist(blocking=True)
spark.catalog.clearCache()

job_end_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

new_data = [(
    str(job_start_time),
    str(job_end_time),
    str(old_ts1),
    str(old_ts2)
)]

schema = StructType([
    StructField("Latest_Timestamp",     StringType(), True),
    StructField("Job_completion_Time", StringType(), True),
    StructField("Previous_Timestamp",   StringType(), True),
    StructField("Earlier_Timestamp",    StringType(), True)
])

updated_df = spark.createDataFrame(new_data, schema)

control_temp_prefix = (
    f"bronze/control_file/"
    f"temp_{datetime.now().strftime('%Y%m%d_%H%M%S')}/"
)
control_temp_path = f"s3://{bucket}/{control_temp_prefix}"

updated_df.coalesce(1) \
    .write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(control_temp_path)

response = s3.list_objects_v2(Bucket=bucket, Prefix=control_temp_prefix)
csv_part = next(
    (o['Key'] for o in response.get('Contents', [])
     if "part-" in o['Key'] and o['Key'].endswith(".csv")),
    None
)
if not csv_part:
    raise Exception("No control CSV part file found in temp location.")

try:
    s3.delete_object(Bucket=bucket, Key=control_file_key)
except ClientError as e:
    if e.response['Error']['Code'] != 'NoSuchKey':
        raise

s3.copy_object(
    Bucket=bucket,
    CopySource={'Bucket': bucket, 'Key': csv_part},
    Key=control_file_key
)

s3.delete_objects(
    Bucket=bucket,
    Delete={'Objects': [{'Key': o['Key']} for o in response.get('Contents', [])]}
)

print(f"Control file updated.")
print(f"  New Latest_Timestamp   : {job_start_time}")
print(f"  New Job_Completion_Time: {job_end_time}")
print(f"  New Previous_Timestamp : {old_ts1}")
print(f"  New Earlier_Timestamp  : {old_ts2}")

job.commit()

