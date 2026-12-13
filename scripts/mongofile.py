#Acitive mongodb
import requests
import os
from pymongo import MongoClient

client = MongoClient('mongodb://mongo:27017')

db = client['project_2']
collection = db['country_data']

#Pull data in using url found: https://restcountries.com/docs/countries#base-url-and-versioning
url = "https://api.restcountries.com/countries/v5"

#Using a for loop since their is a limit of 100 countries for the free version
country_data = []
for block in [0,100,200]:
    access_key={"Authorization": os.environ["REST_COUNTRIES_API_KEY"]}
    response = requests.get(url, headers=access_key, 
                            params={"response_fields": "codes.alpha_3,names.common,region,landlocked"
                                    ",borders,memberships.oecd,languages,"
                                    "memberships.eu","limit": 100, "offset": block})
    
    country_data.extend(response.json()["data"]["objects"])

collection.delete_many({})
collection.insert_many(country_data)
print(collection.count_documents({}))

#Running through docker
#docker compose run --rm app python scripts/mongofile.py