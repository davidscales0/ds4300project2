import json
from datetime import datetime, timezone

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = "project2-landing"
S3_ENDPOINT = "http://floci:4566"
SILVER = "lake.silver"
GOLD = "lake.gold"

s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id="test",
                  aws_secret_access_key="test", region_name="us-east-1")

spark = (
    SparkSession.builder.appName("gold")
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
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {GOLD}")


# writes a curated Iceberg table; createOrReplace keeps reruns safe
def write_gold(df, table):
    df.withColumn("gold_loaded_at", F.current_timestamp()) \
      .writeTo(f"{GOLD}.{table}").using("iceberg").createOrReplace()
    print(f"{GOLD}.{table}: {spark.table(f'{GOLD}.{table}').count()} rows")



meta_cols = ["is_duplicate_key", "raw_load_date", "silver_loaded_at"]
wb = spark.table(f"{SILVER}.world_bank").drop(*meta_cols)
undp = spark.table(f"{SILVER}.undp").drop(*meta_cols)
countries = spark.table(f"{SILVER}.countries").drop(*meta_cols)
borders = spark.table(f"{SILVER}.country_borders")
languages = spark.table(f"{SILVER}.country_languages")


# build one list of every country code seen in any dataset, with a true/false flag for which datasets it appears in
def codes_in(df, flag):
    return df.select("country_code", "country_name").withColumn(flag, F.lit(True))

all_codes = (codes_in(countries, "in_rest_countries")
             .join(codes_in(undp, "in_undp").drop("country_name"), "country_code", "full_outer")
             .join(codes_in(wb, "in_world_bank").withColumnRenamed("country_name", "wb_name"),
                   "country_code", "full_outer")
             .withColumn("country_name", F.coalesce("country_name", "wb_name"))
             .drop("wb_name")
             .na.fill(False, ["in_world_bank", "in_undp", "in_rest_countries"]))

# World Bank groupings (World, income groups, regions) are not countries, so they're matched by name
AGGREGATES = (r"(?i)(income|world|\barea\b|countries|small states|ida |ibrd|"
              r"dividend|members|\(excluding|& |total|fragile|indebted|"
              r"least developed|sub-saharan|central europe|east asia|south asia|"
              r"latin america|middle east|north america|european union|"
              r"africa eastern|africa western|not classified)")

# hypothesized reason each unmatched code failed to join
reason = (
    F.when(F.col("country_name") == "Kosovo",
           "Kosovo has no official ISO code; each source uses a different one")
    .when(F.col("country_code") == "CHI",
          "World Bank combines Jersey and Guernsey into 'Channel Islands'")
    .when(F.col("in_world_bank") & F.col("country_name").rlike(AGGREGATES),
          "World Bank regional/income aggregate, not a country")
    .when(F.col("in_world_bank") & F.col("in_rest_countries"),
          "Territory/economy with World Bank data but no UNDP HDI ranking")
    .when(F.col("in_rest_countries"),
          "Territory/dependency not reported by World Bank or UNDP")
    .otherwise("Needs manual review")
)

join_exceptions = (all_codes
                   .filter(~(F.col("in_world_bank") & F.col("in_undp") & F.col("in_rest_countries")))
                   .withColumn("hypothesized_reason", reason))
write_gold(join_exceptions, "join_exceptions")



# inner join of all three datasets on country_code - one row per
# country found in all three. Border and language counts come from the child tables
border_counts = borders.groupBy("country_code").agg(F.count("*").alias("border_count"))
language_counts = languages.groupBy("country_code").agg(
    F.count("*").alias("language_count"),
    F.array_join(F.sort_array(F.collect_set("languages_name")), ", ").alias("languages"))

country_profile = (
    countries.select("country_code", "country_name", "region", "landlocked",
                     F.col("memberships_eu").alias("is_eu_member"),
                     F.col("memberships_oecd").alias("is_oecd_member"))
    .join(undp.drop("country_name", "country_name_norm"), "country_code")
    .join(wb.drop("country_name", "country_name_norm"), "country_code")
    .join(border_counts, "country_code", "left")
    .join(language_counts, "country_code", "left")
    .na.fill(0, ["border_count", "language_count"])
)
write_gold(country_profile, "country_profile")

# this answers business question one, with the idea that each row is a region and landlocked/coastal set
# the accompanying metrics and correlations answer the question by comparing groups 
q1_base = (country_profile
           .filter(F.col("air_pollution_pm25").isNotNull() & F.col("hdi").isNotNull())
           .withColumn("geography", F.when(F.col("landlocked"), "Landlocked").otherwise("Coastal")))


def q1_stats(grouped):
    return grouped.agg(
        F.count("*").alias("country_count"),
        F.round(F.avg("air_pollution_pm25"), 2).alias("avg_pm25"),
        F.round(F.avg("hdi"), 3).alias("avg_hdi"),
        F.round(F.avg("life_expectancy_years"), 2).alias("avg_life_expectancy_years"),
        F.round(F.corr("air_pollution_pm25", "hdi"), 3).alias("corr_pm25_hdi"),
        F.round(F.corr("air_pollution_pm25", "life_expectancy_years"), 3)
         .alias("corr_pm25_life_expectancy"),
    )


# stats by region + geography, plus "All regions" rows to compare landlocked vs coastal overall
q1 = (q1_stats(q1_base.groupBy("region", "geography"))
      .unionByName(q1_stats(q1_base.groupBy("geography")).withColumn("region", F.lit("All regions")))
      .withColumn("small_sample", F.col("country_count") < 5))
write_gold(q1, "q1_pollution_by_geography")


# this answers business question two, with the idea that countries are grouped by language group. 
# with each row representing a language group, this can again compare the other present metrics to answer the question.
q2_base = (country_profile
           .filter(F.col("language_count") > 0)
           .withColumn("language_group",
                       F.when(F.col("language_count") >= 4, "4+")
                        .otherwise(F.col("language_count").cast("string"))))

Q2_METRICS = ["expected_years_schooling", "mean_years_schooling",
              "electricity_access_pct", "hdi"]

q2_groups = q2_base.groupBy("language_group").agg(
    F.count("*").alias("country_count"),
    *[F.round(F.avg(m), 3).alias(f"avg_{m}") for m in Q2_METRICS])
write_gold(q2_groups, "q2_languages_development")

# correlation between number of languages and each metric across all countries (-1 to 1, near 0 = no relationship)
q2_corr = spark.createDataFrame(
    [(m, round(q2_base.select(F.corr("language_count", m)).first()[0], 3)) for m in Q2_METRICS],
    "metric string, corr_with_language_count double")
write_gold(q2_corr, "q2_language_correlations")


# counts of rows from each dataset that fail to join, by reason,
# saved to S3 for documentation
report = {
    "countries_in_all_three": country_profile.count(),
    "failed_to_join": {
        "world_bank": join_exceptions.filter("in_world_bank").count(),
        "undp": join_exceptions.filter("in_undp").count(),
        "rest_countries": join_exceptions.filter("in_rest_countries").count(),
    },
    "by_reason": {r["hypothesized_reason"]: r["count"]
                  for r in join_exceptions.groupBy("hypothesized_reason").count().collect()},
}
now = datetime.now(timezone.utc)
s3.put_object(
    Bucket=BUCKET,
    Key=f"manifests/gold/{now:%Y-%m-%d}/join_report-{now:%Y%m%d}.json",
    Body=json.dumps(report, indent=2).encode(),
)
print(json.dumps(report, indent=2))

spark.stop()