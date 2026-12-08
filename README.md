# Building an ETF Pipeline, With a Developmental Economics Focus

## Datasets Used:

World Bank WDI's: https://datatopics.worldbank.org/world-development-indicators/
 - Pulling in sustainability-related CSV table
Rest Countries API: https://restcountries.com/docs/countries
 - Fields pulled in: codes.alpha_3, names.common, region, landlocked, borders, memberships.oecd, languages, memberships.eu

UNDP Human Devlopment Index: https://hdr.undp.org/data-center/documentation-and-downloads
 -Using table 1 of the UNDP index featuring HDI metrics
 -Join key is done on 3-digit coutry code 
 
## Business Questions Considered:
