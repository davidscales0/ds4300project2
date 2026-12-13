import json
import unicodedata
from datetime import datetime, timezone

import boto3
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

BUCKET = "project2-landing"
S3_ENDPOINT = "http://floci:4566"
SILVER = "lake.silver"

s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id="test",
                  aws_secret_access_key="test", region_name="us-east-1")

# Spark session setup - Iceberg catalog stored in S3 (floci),
# plus the extra jars Spark needs to talk to Iceberg and S3
spark = (
    SparkSession.builder.appName("silver")
    .config("spark.jars.packages",
            "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0,"
            "org.apache.hadoop:hadoop-aws:3.4.1,"
            "software.amazon.awssdk:bundle:2.24.6")
    .config("spark.jars.ivy", "/tmp/.ivy2")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lake.type", "hadoop")
    .config("spark.sql.catalog.lake.warehouse", f"s3a://{BUCKET}/warehouse")
    .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
    .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
    .config("spark.hadoop.fs.s3a.access.key", "test")
    .config("spark.hadoop.fs.s3a.secret.key", "test")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER}")



# finds the most recent raw/<dataset>/<date>/ folder so only the
# latest load is cleaned (older loads aren't mixed in)
def latest_raw_path(dataset):
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    latest = sorted(p["Prefix"] for p in resp["CommonPrefixes"])[-1]
    load_date = latest.rstrip("/").split("/")[-1]
    return f"s3a://{BUCKET}/{latest}", load_date


#  removes accents from names (Côte d'Ivoire -> Cote d'Ivoire) so the
# same country is spelled the same way across datasets
@F.udf(T.StringType())
def strip_accents(s):
    if s is None:
        return None
    return "".join(c for c in unicodedata.normalize("NFKD", s)
                   if not unicodedata.combining(c))


# join key normalization - trim whitespace, upper case, empty -> null.
# Leading zeros don't apply since the keys are ISO alpha-3 letter codes
def norm_code(col):
    c = F.upper(F.trim(col))
    return F.when(c == "", None).otherwise(c)


# normalized country name (no accents, lower case, single spaces),
# kept as a backup way to match countries
def norm_name(col):
    return F.lower(F.trim(F.regexp_replace(strip_accents(col), r"\s+", " ")))


# explicit numeric types; try_cast turns placeholders like '..' into
# null instead of crashing
def to_double(col):
    return F.expr(f"try_cast(`{col}` AS DOUBLE)")


def to_int(col):
    return F.expr(f"try_cast(try_cast(`{col}` AS DOUBLE) AS INT)")


cleaning_report = {}


# duplicate handling - remove rows with no join key, remove exact
# duplicate rows, and FLAG (not remove) rows sharing a key with different
# values. Counts go into the cleaning report
def clean_duplicates(df, key, table):
    raw_rows = df.count()
    df = df.filter(F.col(key).isNotNull())
    with_key = df.count()
    df = df.dropDuplicates()
    deduped = df.count()
    df = df.withColumn("is_duplicate_key",
                       F.count(F.lit(1)).over(Window.partitionBy(key)) > 1)
    cleaning_report[table] = {
        "raw_rows": raw_rows,
        "removed_null_key": raw_rows - with_key,
        "removed_exact_duplicates": with_key - deduped,
        "flagged_duplicate_key": df.filter("is_duplicate_key").count(),
        "final_rows": deduped,
    }
    return df


# writes an Iceberg table; createOrReplace means rerunning the script
# replaces the table instead of adding duplicate rows
def write_iceberg(df, table, load_date):
    (df.withColumn("raw_load_date", F.lit(load_date).cast("date"))
       .withColumn("silver_loaded_at", F.current_timestamp())
       .writeTo(f"{SILVER}.{table}").using("iceberg").createOrReplace())
    print(f"{SILVER}.{table}: {spark.table(f'{SILVER}.{table}').count()} rows")


#world bank data

#read the raw CSV as all strings, then rename columns and set types
wb_path, wb_date = latest_raw_path("world_bank")
wb_raw = spark.read.option("header", True).csv(wb_path)

world_bank = wb_raw.select(
    norm_code(F.col("Abbreviation")).alias("country_code"),
    F.trim("Country").alias("country_name"),
    norm_name(F.col("Country")).alias("country_name_norm"),
    to_double("Drinking_Water_%").alias("drinking_water_pct"),
    to_double("Sanitation_Services_%").alias("sanitation_services_pct"),
    to_double("Electricity_Access_%").alias("electricity_access_pct"),
    to_double("Renewable_Energy_%").alias("renewable_energy_pct"),
    to_double("Urban_Slums_%").alias("urban_slums_pct"),
    to_double("Air_Pollution_PM2.5").alias("air_pollution_pm25"),
    to_double("Adjusted_Net_Savings_%").alias("adjusted_net_savings_pct"),
    to_double("Protected_Areas_%").alias("protected_areas_pct"),
    to_double("Intentional_Homicides").alias("intentional_homicides_per_100k"),
    to_double("Internet_Access_%").alias("internet_access_pct"),
)
write_iceberg(clean_duplicates(world_bank, "country_code", "world_bank"),
              "world_bank", wb_date)


#undp


# same approach as World Bank; the leftover "Unnamed" columns from
# the Excel sheet are not selected, so they're dropped
undp_path, undp_date = latest_raw_path("undp")
undp_raw = spark.read.option("header", True).csv(undp_path)

undp = undp_raw.select(
    norm_code(F.col("Abbreviation")).alias("country_code"),
    F.trim("Country").alias("country_name"),
    norm_name(F.col("Country")).alias("country_name_norm"),
    to_int("HDI_Rank").alias("hdi_rank"),
    to_double("HDI").alias("hdi"),
    to_double("Life Expectancy").alias("life_expectancy_years"),
    to_double("Years of Schooling").alias("expected_years_schooling"),
    to_double("Mean Years of Schooling").alias("mean_years_schooling"),
    to_double("GNI Per Capita").alias("gni_per_capita"),
    to_int("GNI Rank Minus HDI Rank").alias("gni_rank_minus_hdi_rank"),
    to_int("HDI_Rank_2024").alias("hdi_rank_2024"),
)
write_iceberg(clean_duplicates(undp, "country_code", "undp"), "undp", undp_date)


# REST countries
c_path, c_date = latest_raw_path("rest_countries")
c_raw = spark.read.json(c_path)

#flatten the nested JSON objects (codes, names, memberships) into
#columns with explicit types. _id and _meta are not needed, so not selected
countries = c_raw.select(
    norm_code(F.col("codes.alpha_3")).alias("country_code"),
    F.trim("names.common").alias("country_name"),
    norm_name(F.col("names.common")).alias("country_name_norm"),
    F.col("region").cast("string"),
    F.col("landlocked").cast("boolean"),
    F.col("memberships.eu").cast("boolean").alias("memberships_eu"),
    F.col("memberships.oecd").cast("boolean").alias("memberships_oecd"),
)
write_iceberg(clean_duplicates(countries, "country_code", "countries"),
              "countries", c_date)


# this is exploding arrays into child tables
# Rows from countries without a code are removed since they can't be joined
def child_table(df, table):
    raw_rows = df.count()
    df = df.filter(F.col("country_code").isNotNull()).dropDuplicates()
    cleaning_report[table] = {"raw_rows": raw_rows,
                              "removed_null_key_or_duplicate": raw_rows - df.count(),
                              "final_rows": df.count()}
    write_iceberg(df, table, c_date)


# give a row per bordering country pair
borders = (c_raw
           .select(norm_code(F.col("codes.alpha_3")).alias("country_code"),
                   F.explode("borders").alias("border"))
           .select("country_code", norm_code(F.col("border")).alias("border_country_code")))
child_table(borders, "country_borders")

# defines one row per language of a country
languages = (c_raw
             .select(norm_code(F.col("codes.alpha_3")).alias("country_code"),
                     F.explode("languages").alias("lang"))
             .select("country_code",
                     F.trim("lang.name").alias("languages_name"),
                     F.trim("lang.native_name").alias("languages_native_name"),
                     F.trim("lang.iso639_1").alias("languages_iso639_1"),
                     F.trim("lang.iso639_3").alias("languages_iso639_3")))
child_table(languages, "country_languages")


# this saves the counts removed/flagged for each table to S3 as documentation
now = datetime.now(timezone.utc)
s3.put_object(
    Bucket=BUCKET,
    Key=f"manifests/silver/{now:%Y-%m-%d}/cleaning_report-{now:%Y%m%d}.json",
    Body=json.dumps({"run_at": now.isoformat(), "tables": cleaning_report}, indent=2).encode(),
)
print(json.dumps(cleaning_report, indent=2))

spark.stop()