#SQL File for Project

import pandas as pd
from sqlalchemy import create_engine
import psycopg

#World Bank Data
#Pulling in data and isolating data rows
world_bank_data = pd.read_csv("/project/data/World_Bank_Global_goals_promoting_sustainability.csv")
world_bank_data = world_bank_data.iloc[3:268].reset_index(drop=True)

#Renaming Cols to standerd form
world_bank_data.columns = ["Abbreviation","Country","Drinking_Water_%","Sanitation_Services_%", "Electricity_Access_%", "Renewable_Energy_%",
    "Urban_Slums_%", "Air_Pollution_PM2.5", "Adjusted_Net_Savings_%", "Protected_Areas_%", "Intentional_Homicides","Internet_Access_%"]

#UNDP Data
#Pulling in data and isolating data rows
UNDP_data = pd.read_excel("/project/data/UNDP_Statistical_Annex_HDI_Table.xlsx")
UNDP_data = UNDP_data.iloc[5:198].reset_index(drop=True)

UNDP_data = UNDP_data.rename(columns={"Unnamed: 0": "HDI_Rank", "Unnamed: 1": "Abbreviation", "Table 1. Human Development Index and its components":"Country",
                                      "Unnamed: 3": "HDI", "Unnamed: 5": "Life Expectancy", "Unnamed: 7": "Years of Schooling", "Unnamed: 9": "Mean Years of Schooling",
                                      "Unnamed: 11": "GNI Per Capita", "Unnamed: 13": "GNI Rank Minus HDI Rank", "Unnamed: 15": "HDI_Rank_2024"})

#Activating Postgres SQL and loading sets in Postgres
postgres_engine = create_engine("postgresql+psycopg://project2:mike123@postgres:5432/projectdb")    
world_bank_data.to_sql("world_bank", postgres_engine, index=False, if_exists="replace")
UNDP_data.to_sql("undp", postgres_engine, index=False, if_exists="replace")

#Run within docker and open in SQL:
#docker compose run --rm app python scripts/sqlfile.py
#docker compose exec postgres psql -U project2 -d projectdb
#run SELECT (*) FROM X to retrieve row count for each dataset