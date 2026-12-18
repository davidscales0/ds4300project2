import json
import os
import time
import boto3
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

BUCKET = "project2-landing"
S3_ENDPOINT = "http://floci:4566"
DATABASE = "project2_gold"
RESULTS_LOCATION = f"s3://{BUCKET}/athena-results/"
REPORT_PATH = "/project/docs/athena_results.md"

aws = dict(endpoint_url=S3_ENDPOINT, aws_access_key_id="test",
           aws_secret_access_key="test", region_name="us-east-1")
s3 = boto3.client("s3", **aws)
glue = boto3.client("glue", **aws)


def athena(action, **params):
    request = AWSRequest(
        method="POST", url=S3_ENDPOINT + "/", data=json.dumps(params),
        headers={"Content-Type": "application/x-amz-json-1.1",
                 "X-Amz-Target": f"AmazonAthena.{action}"})
    SigV4Auth(Credentials("test", "test"), "athena", "us-east-1").add_auth(request)
    response = requests.post(request.url, data=request.body, headers=dict(request.headers))
    if response.status_code != 200:
        raise RuntimeError(f"Athena {action} failed: {response.text}")
    return response.json()

GOLD_TABLES = ["country_profile", "join_exceptions", "q1_pollution_by_geography",
               "q2_languages_development", "q2_language_correlations"]


# current metadata
def current_metadata(table):
    prefix = f"warehouse/gold/{table}/metadata/"
    hint = s3.get_object(Bucket=BUCKET, Key=prefix + "version-hint.text")
    version = hint["Body"].read().decode().strip()
    key = f"{prefix}v{version}.metadata.json"
    metadata = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    return f"s3://{BUCKET}/{key}", metadata


# converts Iceberg column types into the type names Glue/Athena use
GLUE_TYPES = {"long": "bigint", "int": "int", "double": "double", "float": "float",
              "string": "string", "boolean": "boolean", "date": "date",
              "timestamp": "timestamp", "timestamptz": "timestamp"}


def glue_columns(metadata):
    schema = next(s for s in metadata["schemas"]
                  if s["schema-id"] == metadata["current-schema-id"])
    return [{"Name": f["name"], "Type": GLUE_TYPES.get(f["type"], "string")}
            for f in schema["fields"]]


try:
    glue.create_database(DatabaseInput={"Name": DATABASE})
except glue.exceptions.AlreadyExistsException:
    pass

# register each gold table as an Iceberg table pointing at its current
# metadata file. If it's already registered, update it so Athena sees the latest version written by gold.py
for table in GOLD_TABLES:
    metadata_location, metadata = current_metadata(table)
    table_input = {
        "Name": table,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"table_type": "ICEBERG", "metadata_location": metadata_location},
        "StorageDescriptor": {
            "Columns": glue_columns(metadata),
            "Location": f"s3://{BUCKET}/warehouse/gold/{table}",
        },
    }
    try:
        glue.create_table(DatabaseName=DATABASE, TableInput=table_input)
    except glue.exceptions.AlreadyExistsException:
        glue.update_table(DatabaseName=DATABASE, TableInput=table_input)
    print(f"Registered {DATABASE}.{table}")


#test
# the saved Athena queries; each one answers part of a business question:
# first query: assesses the first question, selects the relevant values from pollution by geo
# and orders by geo
# second query: similar to first query, but with a regional focus and presenting correlations
# third query: meant for assessing the second question, and presents developmental metrics grouped by language
# fourth query: similar to second query, presents correlations between lang and development indicators 
QUERIES = {
    "q1_landlocked_vs_coastal": (
        "Business question 1: air pollution vs. human development, landlocked vs. coastal",
        """
        SELECT geography, country_count, avg_pm25, avg_hdi, avg_life_expectancy_years,
               corr_pm25_hdi, corr_pm25_life_expectancy
        FROM q1_pollution_by_geography
        WHERE region = 'All regions'
        ORDER BY geography
        """), 
    "q1_by_region": (
        "Business question 1: air pollution vs. human development by region and geography",
        """
        SELECT region, geography, country_count, avg_pm25, avg_hdi,
               avg_life_expectancy_years, corr_pm25_hdi, corr_pm25_life_expectancy
        FROM q1_pollution_by_geography
        WHERE region <> 'All regions' AND small_sample = false
        ORDER BY region, geography
        """),
    "q2_language_groups": (
        "Business question 2: education and electricity by number of official languages",
        """
        SELECT language_group, country_count, avg_expected_years_schooling,
               avg_mean_years_schooling, avg_electricity_access_pct, avg_hdi
        FROM q2_languages_development
        ORDER BY language_group
        """),
    "q2_correlations": (
        "Business question 2: correlation between number of languages and development",
        """
        SELECT metric, corr_with_language_count
        FROM q2_language_correlations
        ORDER BY corr_with_language_count
        """),
}

# runs a query in Athena, waits for it to finish, and returns the rows (the first row is the column names)
def run_query(sql):
    qid = athena(
        "StartQueryExecution",
        QueryString=sql,
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": RESULTS_LOCATION},
    )["QueryExecutionId"]
    while True:
        status = athena("GetQueryExecution", QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"Query failed: {status.get('StateChangeReason')}")
    rows = athena("GetQueryResults", QueryExecutionId=qid)["ResultSet"]["Rows"]
    return [[col.get("VarCharValue", "") for col in row["Data"]] for row in rows]


lines = ["# Athena query results", ""]
for name, (description, sql) in QUERIES.items():
    rows = run_query(sql.strip())
    lines += [f"## {name}", "", description, "", "```sql", sql.strip(), "```", ""]
    lines.append("| " + " | ".join(rows[0]) + " |")
    lines.append("|" + "---|" * len(rows[0]))
    lines += ["| " + " | ".join(r) + " |" for r in rows[1:]]
    lines.append("")
    print(f"Ran {name}: {len(rows) - 1} rows")

os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
with open(REPORT_PATH, "w", encoding="utf-8") as f:
    f.write("\n".join(lines))
print(f"Results written to docs/athena_results.md") 