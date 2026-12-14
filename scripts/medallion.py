import boto3
import json
from pymongo import MongoClient
import pandas as pd
from sqlalchemy import create_engine
from datetime import datetime, timezone
from bson.json_util import dumps

#Boto
s3 = boto3.client("s3",endpoint_url="http://floci:4566",
    aws_access_key_id="test",
    aws_secret_access_key="test")

# Create the bucket if it doesn't exist yet
try:
    s3.create_bucket(Bucket="project2-landing")
except s3.exceptions.ClientError as e:
    if e.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
        raise

#To run medallion in terminal
#docker compose run --rm app python scripts/medallion.py

#Mongo data
client = MongoClient('mongodb://mongo:27017')
db = client['project_2']
collection = db['country_data']
country_data = list(collection.find({}))

#SQL data
postgres_engine = create_engine("postgresql+psycopg://project2:mike123@postgres:5432/projectdb")    
world_bank_data = pd.read_sql("SELECT * FROM world_bank", postgres_engine)
UNDP_data = pd.read_sql("SELECT * FROM undp", postgres_engine)

#-------------------------------------------------------------------------------------------------------------------

#Loading data into S3 Note: referene generate_load.py on prof github for syntax

BUCKET = "project2-landing"
date_loaded = datetime.now(timezone.utc)

s3.put_object(
    Bucket=BUCKET,
    Key=f"raw/world_bank/{date_loaded:%Y-%m-%d}/world_bank-{date_loaded:%Y%m%d}.csv",
    Body=world_bank_data.to_csv(index=False).encode(),
)

s3.put_object(
    Bucket=BUCKET,
    Key=f"raw/undp/{date_loaded:%Y-%m-%d}/undp-{date_loaded:%Y%m%d}.csv",
    Body=UNDP_data.to_csv(index=False).encode(),
)
    
s3.put_object(
    Bucket=BUCKET,
    Key=f"raw/rest_countries/{date_loaded:%Y-%m-%d}/countries-{date_loaded:%Y%m%d}.jsonl",
    Body="\n".join(dumps(country) for country in country_data).encode(),
)

#--------------------------------------------------------------------------------------------------

#Creating manifest: referene generate_load.py on prof github for syntax

world_bank_manifest = {
            "Data": "World_bank",
            "Type": "Postgres_SQL",
            "received_at": date_loaded.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "file": f"world_bank-{date_loaded:%Y%m%d}.csv",
            "rows": len(world_bank_data)
        }

UNDP_manifest = {
            "Data": "UNDP",
            "Type": "Postgres_SQL",
            "received_at": date_loaded.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "file": f"undp-{date_loaded:%Y%m%d}.csv",
            "rows": len(UNDP_data)
        }

country_manifest = {
            "Data": "REST_Countries",
            "Type": "MongoDB",
            "received_at": date_loaded.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "file": f"countries-{date_loaded:%Y%m%d}.jsonl",
            "rows": len(country_data)
        }


#Uploading to S3

s3.put_object(
    Bucket=BUCKET,
    Key=f"manifests/world_bank/{date_loaded:%Y-%m-%d}/manifest-{date_loaded:%Y%m%d}.json",
    Body=json.dumps(world_bank_manifest).encode(),
)

s3.put_object(
    Bucket=BUCKET,
    Key=f"manifests/undp/{date_loaded:%Y-%m-%d}/manifest-{date_loaded:%Y%m%d}.json",
    Body=json.dumps(UNDP_manifest).encode(),
)

s3.put_object(
    Bucket=BUCKET,
    Key=f"manifests/rest_countries/{date_loaded:%Y-%m-%d}/manifest-{date_loaded:%Y%m%d}.json",
    Body=json.dumps(country_manifest).encode(),
)

for obj in s3.list_objects_v2(Bucket=BUCKET, Prefix="manifests/")["Contents"]:
    print(obj["Key"], obj["LastModified"])
    
objects = s3.list_objects_v2(Bucket=BUCKET)

for obj in objects["Contents"]:
    print(obj["Key"], obj["LastModified"])

print("Total objects:", objects["KeyCount"])