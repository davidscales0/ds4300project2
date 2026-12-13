
# This doesn't need to be run for pipeline

import json
import os
import sys
from datetime import datetime, timezone

import boto3
import pandas as pd
import pyspark
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sqlalchemy import create_engine

BUCKET = "project2-landing"
S3_ENDPOINT = "http://floci:4566"
CATALOG = "lake"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"
WAREHOUSE = f"s3a://{BUCKET}/warehouse"


TRACE_CODES = ["USA", "BOL", "CIV"]

REPORT_PATH = "/project/docs/validation_report.md"

s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id="test",
                  aws_secret_access_key="test", region_name="us-east-1")
postgres_engine = create_engine("postgresql+psycopg://project2:mike123@postgres:5432/projectdb")
mongo = MongoClient("mongodb://mongo:27017")["project_2"]["country_data"]


def spark_packages():
    major = int(pyspark.__version__.split(".")[0])
    if major >= 4:
        return ",".join([
            "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0",
            "org.apache.hadoop:hadoop-aws:3.4.1",
            "software.amazon.awssdk:bundle:2.24.6",
        ])
    return ",".join([
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1",
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    ])


spark = (
    SparkSession.builder.appName("project2-validate")
    .config("spark.jars.packages", spark_packages())
    .config("spark.jars.ivy", "/tmp/.ivy2")
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
    .config(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE)
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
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


def latest_raw_path(dataset):
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"raw/{dataset}/", Delimiter="/")
    prefixes = sorted(p["Prefix"] for p in resp.get("CommonPrefixes", []))
    return f"s3a://{BUCKET}/{prefixes[-1]}"


md = []           # lines for the markdown report


def out(line=""):
    print(line)
    md.append(line)


def md_table(headers, rows):
    out("| " + " | ".join(headers) + " |")
    out("|" + "---|" * len(headers))
    for r in rows:
        out("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
    out()


now = datetime.now(timezone.utc)
out(f"# Pipeline validation report")
out(f"Run at {now:%Y-%m-%d %H:%M} UTC")
out()


out("## 1. Row counts: source -> raw -> clean -> curated")
out()

pg_wb = pd.read_sql("SELECT * FROM world_bank", postgres_engine)
pg_undp = pd.read_sql("SELECT * FROM undp", postgres_engine)

source = {"world_bank": len(pg_wb), "undp": len(pg_undp),
          "rest_countries": mongo.count_documents({})}

raw_wb = spark.read.option("header", True).csv(latest_raw_path("world_bank"))
raw_undp = spark.read.option("header", True).csv(latest_raw_path("undp"))
raw_countries = spark.read.json(latest_raw_path("rest_countries"))
raw = {"world_bank": raw_wb.count(), "undp": raw_undp.count(),
       "rest_countries": raw_countries.count()}

silver = {"world_bank": spark.table(f"{SILVER}.world_bank").count(),
          "undp": spark.table(f"{SILVER}.undp").count(),
          "rest_countries": spark.table(f"{SILVER}.countries").count()}

profile = spark.table(f"{GOLD}.country_profile")
gold = profile.count()

count_rows = []
count_results = {}
for d in ["world_bank", "undp", "rest_countries"]:
    notes = []
    if raw[d] != source[d]:
        notes.append(f"source->raw differs by {source[d] - raw[d]} (should be 0: extract is a straight copy)")
    if silver[d] != raw[d]:
        notes.append(f"{raw[d] - silver[d]} rows removed in cleaning (missing country code / exact duplicates)")
    if gold != silver[d]:
        notes.append(f"{silver[d] - gold} not in all three datasets (see lake.gold.join_exceptions)")
    count_rows.append([d, source[d], raw[d], silver[d], gold, "; ".join(notes) or "no differences"])
    count_results[d] = {"source": source[d], "raw": raw[d], "silver": silver[d],
                        "gold_country_profile": gold}

md_table(["Dataset", "Source system", "Raw (S3)", "Clean (silver)",
          "Curated (gold country_profile)", "Notes"], count_rows)

source_raw_ok = all(raw[d] == source[d] for d in raw)
out(f"Source and raw counts match: **{'PASS' if source_raw_ok else 'FAIL'}**")
out()

# Child tables: compare exploded rows to the raw arrays
raw_border_rows = raw_countries.select(F.explode("borders")).count()
raw_lang_rows = raw_countries.select(F.explode("languages")).count()
silver_border_rows = spark.table(f"{SILVER}.country_borders").count()
silver_lang_rows = spark.table(f"{SILVER}.country_languages").count()
md_table(["Child table", "Array elements in raw JSON", "Clean (silver) rows", "Difference"], [
    ["country_borders", raw_border_rows, silver_border_rows, raw_border_rows - silver_border_rows],
    ["country_languages", raw_lang_rows, silver_lang_rows, raw_lang_rows - silver_lang_rows],
])
out("Differences in the child tables are rows belonging to countries with no country code, "
    "which were removed in cleaning.")
out()


# ---------------------------------------------------------------------------
# 2. Join key checks
# ---------------------------------------------------------------------------

out("## 2. Join key checks (not null, unique where expected)")
out()

KEY_CHECKS = [
    # table, key columns, should the key be unique?
    (f"{SILVER}.world_bank", ["country_code"], True),
    (f"{SILVER}.undp", ["country_code"], True),
    (f"{SILVER}.countries", ["country_code"], True),
    (f"{SILVER}.country_borders", ["country_code", "border_country_code"], True),
    (f"{SILVER}.country_languages", ["country_code", "languages_name"], True),
    (f"{GOLD}.country_profile", ["country_code"], True),
    (f"{GOLD}.join_exceptions", ["country_code"], True),
    (f"{GOLD}.q1_pollution_by_geography", ["region", "geography"], True),
    (f"{GOLD}.q2_languages_development", ["language_group"], True),
    (f"{GOLD}.q2_language_correlations", ["metric"], True),
]

key_rows = []
key_results = {}
all_keys_ok = True
for table, cols, must_be_unique in KEY_CHECKS:
    df = spark.table(table)
    total = df.count()
    null_cond = None
    for c in cols:
        cond = F.col(c).isNull()
        null_cond = cond if null_cond is None else (null_cond | cond)
    nulls = df.filter(null_cond).count()
    dupes = total - df.select(*cols).distinct().count()
    ok = nulls == 0 and (dupes == 0 or not must_be_unique)
    all_keys_ok &= ok
    key_rows.append([table, ", ".join(cols), total, nulls, dupes, "PASS" if ok else "FAIL"])
    key_results[table] = {"key": cols, "rows": total, "null_keys": nulls,
                          "duplicate_keys": dupes, "pass": ok}

md_table(["Table", "Key", "Rows", "Null keys", "Duplicate keys", "Result"], key_rows)

# Referential check: every border code should point at a known country
unknown_borders = (spark.table(f"{SILVER}.country_borders")
                   .join(spark.table(f"{SILVER}.countries").select(
                         F.col("country_code").alias("border_country_code")),
                         "border_country_code", "left_anti"))
n_unknown = unknown_borders.count()
out(f"Border codes that don't match a country in REST Countries: **{n_unknown}**")
if n_unknown:
    codes = [r[0] for r in unknown_borders.select("border_country_code").distinct().collect()]
    out(f"({', '.join(sorted(codes))})")
out()


# ---------------------------------------------------------------------------
# 3. Record traces
# ---------------------------------------------------------------------------

out("## 3. Record traces: source system -> curated tables")
out()

silver_wb = spark.table(f"{SILVER}.world_bank")
silver_undp = spark.table(f"{SILVER}.undp")
silver_c = spark.table(f"{SILVER}.countries")
silver_lang = spark.table(f"{SILVER}.country_languages")
q1 = spark.table(f"{GOLD}.q1_pollution_by_geography")
q2 = spark.table(f"{GOLD}.q2_languages_development")


def first_row(df):
    rows = df.limit(1).collect()
    return rows[0].asDict(recursive=True) if rows else None


trace_results = {}
for code in TRACE_CODES:
    out(f"### {code}")
    out()

    # --- Source systems
    wb_src = pg_wb[pg_wb["Abbreviation"].astype(str).str.strip() == code]
    undp_src = pg_undp[pg_undp["Abbreviation"].astype(str).str.strip() == code]
    doc = mongo.find_one({"codes.alpha_3": code}, {"_id": 0})

    wb_s = wb_src.iloc[0].to_dict() if len(wb_src) else {}
    undp_s = undp_src.iloc[0].to_dict() if len(undp_src) else {}
    doc = doc or {}

    # --- Raw files in S3
    wb_r = first_row(raw_wb.filter(F.trim("Abbreviation") == code)) or {}
    undp_r = first_row(raw_undp.filter(F.trim("Abbreviation") == code)) or {}
    c_r = first_row(raw_countries.filter(F.col("codes.alpha_3") == code)) or {}

    # --- Silver
    wb_c = first_row(silver_wb.filter(F.col("country_code") == code)) or {}
    undp_c = first_row(silver_undp.filter(F.col("country_code") == code)) or {}
    c_c = first_row(silver_c.filter(F.col("country_code") == code)) or {}
    n_lang_silver = silver_lang.filter(F.col("country_code") == code).count()

    # --- Gold
    p = first_row(profile.filter(F.col("country_code") == code)) or {}
    geography = "Landlocked" if p.get("landlocked") else "Coastal"
    q1_row = first_row(q1.filter((F.col("region") == p.get("region")) &
                                 (F.col("geography") == geography))) or {}
    lang_group = "4+" if (p.get("language_count") or 0) >= 4 else str(p.get("language_count"))
    q2_row = first_row(q2.filter(F.col("language_group") == lang_group)) or {}

    langs_src = [l.get("name") for l in doc.get("languages", [])]

    md_table(["Stage", "Location", "Name", "Key", "PM2.5", "Electricity %", "HDI",
              "Life exp.", "Landlocked", "Languages"], [
        ["Source", "Postgres world_bank", wb_s.get("Country"), wb_s.get("Abbreviation"),
         wb_s.get("Air_Pollution_PM2.5"), wb_s.get("Electricity_Access_%"), "", "", "", ""],
        ["Source", "Postgres undp", undp_s.get("Country"), undp_s.get("Abbreviation"),
         "", "", undp_s.get("HDI"), undp_s.get("Life Expectancy"), "", ""],
        ["Source", "MongoDB country_data", doc.get("names", {}).get("common"),
         doc.get("codes", {}).get("alpha_3"), "", "", "", "",
         doc.get("landlocked"), f"{len(langs_src)}: {', '.join(langs_src)}"],
        ["Raw", "S3 raw/world_bank CSV", wb_r.get("Country"), wb_r.get("Abbreviation"),
         wb_r.get("Air_Pollution_PM2.5"), wb_r.get("Electricity_Access_%"), "", "", "", ""],
        ["Raw", "S3 raw/undp CSV", undp_r.get("Country"), undp_r.get("Abbreviation"),
         "", "", undp_r.get("HDI"), undp_r.get("Life Expectancy"), "", ""],
        ["Raw", "S3 raw/rest_countries JSONL",
         (c_r.get("names") or {}).get("common") if c_r else None,
         (c_r.get("codes") or {}).get("alpha_3") if c_r else None, "", "", "", "",
         c_r.get("landlocked"), len(c_r.get("languages") or [])],
        ["Clean", "silver.world_bank", wb_c.get("country_name"), wb_c.get("country_code"),
         wb_c.get("air_pollution_pm25"), wb_c.get("electricity_access_pct"), "", "", "", ""],
        ["Clean", "silver.undp", undp_c.get("country_name"), undp_c.get("country_code"),
         "", "", undp_c.get("hdi"), undp_c.get("life_expectancy_years"), "", ""],
        ["Clean", "silver.countries + country_languages", c_c.get("country_name"),
         c_c.get("country_code"), "", "", "", "", c_c.get("landlocked"), n_lang_silver],
        ["Curated", "gold.country_profile", p.get("country_name"), p.get("country_code"),
         p.get("air_pollution_pm25"), p.get("electricity_access_pct"), p.get("hdi"),
         p.get("life_expectancy_years"), p.get("landlocked"), p.get("language_count")],
    ])
    out(f"- Contributes to **q1_pollution_by_geography** row "
        f"({p.get('region')}, {geography}): {q1_row.get('country_count')} countries, "
        f"avg PM2.5 {q1_row.get('avg_pm25')}, corr(PM2.5, HDI) {q1_row.get('corr_pm25_hdi')}")
    out(f"- Contributes to **q2_languages_development** row (language_group {lang_group}): "
        f"{q2_row.get('country_count')} countries, avg electricity "
        f"{q2_row.get('avg_electricity_access_pct')}%")
    out()

    trace_results[code] = {"in_all_layers": bool(wb_s and undp_s and doc and p)}

out("Values should be identical from source to curated, apart from the intended "
    "changes: text -> numeric types, renamed columns, trimmed/upper-cased codes, "
    "and languages exploded into one row each.")
out()


# ---------------------------------------------------------------------------
# Save report
# ---------------------------------------------------------------------------

overall = source_raw_ok and all_keys_ok
out(f"## Overall result: **{'PASS' if overall else 'FAIL'}**")

os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
with open(REPORT_PATH, "w", encoding="utf-8") as f:
    f.write("\n".join(md) + "\n")
print(f"\nReport written to {REPORT_PATH} (docs/validation_report.md in your project folder)")

s3.put_object(
    Bucket=BUCKET,
    Key=f"manifests/validation/{now:%Y-%m-%d}/validation-{now:%Y%m%d}.json",
    Body=json.dumps({"run_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                     "row_counts": count_results, "key_checks": key_results,
                     "unknown_border_codes": n_unknown, "traces": trace_results,
                     "pass": overall}, indent=2, default=str).encode(),
)

spark.stop()
sys.exit(0 if overall else 1)