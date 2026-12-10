import boto3
from pymongo import MongoClient
import pandas as pd
from sqlalchemy import create_engine
from datetime import datetime, timezone


client_boto = boto3.client("s3",endpoint_url="http://floci:4566",
    aws_access_key_id="test",
    aws_secret_access_key="test")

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

#Loading data into S3

date_loaded = datetime.now(timezone.utc).date().isoformat()
