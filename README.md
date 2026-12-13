# Building an ETF Pipeline, With a Developmental Economics Focus

## Datasets Used:

World Bank WDI's: https://datatopics.worldbank.org/world-development-indicators/
 - Pulling in sustainability-related CSV table
 - Columns to use include Electricity access, Renewable Energy, Airpollution 
Rest Countries API: https://restcountries.com/docs/countries
 - Fields pulled in: codes.alpha_3, names.common, region, landlocked, borders, memberships.oecd, languages, memberships.eu

UNDP Human Devlopment Index: https://hdr.undp.org/data-center/documentation-and-downloads
 -Using table 1 of the UNDP index featuring HDI metrics
 -Join key is done on 3-digit coutry code 
 
## Business Questions Considered:
1.How does the relationship between air pollution and human development differ between landlocked and coastal countries? 

#or How does exposure to air pollution relate to life expectancy across different geographical regions?

2. Does the number of languages within a nation impact its infrastructure and human development related to education and electricity access?

# General Pipeline
1. Pull in World bank and UNDP CSVs into a structured relational PostgreSQL database
2. Pull in the Rest Countries API using JSON
3. Porting all data into S3 Bronze Layer
4. Use spark to clean data and normalize certain date types and naming convections across the 3 sets
5. Create a join key (3-letter country abbriviation) and the join the three tables
6. Validate data and register with Iceberg in AWS Glue
7. Use Athena and inquiry upon 3 SQL related questions
8. Automate with docker compose
