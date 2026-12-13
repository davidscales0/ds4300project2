# Athena query results

## q1_landlocked_vs_coastal

Business question 1: air pollution vs. human development, landlocked vs. coastal

```sql
SELECT geography, country_count, avg_pm25, avg_hdi, avg_life_expectancy_years,
               corr_pm25_hdi, corr_pm25_life_expectancy
        FROM q1_pollution_by_geography
        WHERE region = 'All regions'
        ORDER BY geography
```

| geography | country_count | avg_pm25 | avg_hdi | avg_life_expectancy_years | corr_pm25_hdi | corr_pm25_life_expectancy |
|---|---|---|---|---|---|---|
| Coastal | 149 | 21.62 | 0.761 | 74.11 | -0.274 | -0.159 |
| Landlocked | 42 | 25.45 | 0.699 | 70.91 | -0.654 | -0.586 |

## q1_by_region

Business question 1: air pollution vs. human development by region and geography

```sql
SELECT region, geography, country_count, avg_pm25, avg_hdi,
               avg_life_expectancy_years, corr_pm25_hdi, corr_pm25_life_expectancy
        FROM q1_pollution_by_geography
        WHERE region <> 'All regions' AND small_sample = false
        ORDER BY region, geography
```

| region | geography | country_count | avg_pm25 | avg_hdi | avg_life_expectancy_years | corr_pm25_hdi | corr_pm25_life_expectancy |
|---|---|---|---|---|---|---|---|
| Africa | Coastal | 38 | 27.0 | 0.615 | 66.94 | -0.286 | -0.363 |
| Africa | Landlocked | 16 | 29.85 | 0.532 | 63.37 | -0.605 | -0.349 |
| Americas | Coastal | 33 | 15.74 | 0.785 | 75.4 | -0.544 | -0.148 |
| Asia | Coastal | 34 | 35.35 | 0.781 | 76.62 | 0.004 | 0.089 |
| Asia | Landlocked | 12 | 31.7 | 0.726 | 72.09 | -0.426 | -0.31 |
| Europe | Coastal | 30 | 12.63 | 0.913 | 80.54 | -0.732 | -0.559 |
| Europe | Landlocked | 12 | 13.79 | 0.887 | 79.7 | -0.753 | -0.535 |
| Oceania | Coastal | 14 | 6.81 | 0.728 | 70.66 | -0.095 | 0.162 |

## q2_language_groups

Business question 2: education and electricity by number of official languages

```sql
SELECT language_group, country_count, avg_expected_years_schooling,
               avg_mean_years_schooling, avg_electricity_access_pct, avg_hdi
        FROM q2_languages_development
        ORDER BY language_group
```

| language_group | country_count | avg_expected_years_schooling | avg_mean_years_schooling | avg_electricity_access_pct | avg_hdi |
|---|---|---|---|---|---|
| 1 | 116 | 13.886 | 9.462 | 89.084 | 0.767 |
| 2 | 49 | 12.922 | 9.226 | 80.918 | 0.71 |
| 3 | 19 | 14.061 | 8.566 | 83.095 | 0.725 |
| 4+ | 9 | 15.131 | 10.917 | 79.211 | 0.798 |

## q2_correlations

Business question 2: correlation between number of languages and development

```sql
SELECT metric, corr_with_language_count
        FROM q2_language_correlations
        ORDER BY corr_with_language_count
```

| metric | corr_with_language_count |
|---|---|
| electricity_access_pct | -0.154 |
| hdi | -0.068 |
| expected_years_schooling | -0.005 |
| mean_years_schooling | 0.018 |
