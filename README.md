# Comparative analysis of Irish food sector among other European countries
This project shows how the price changes from farmers to when it enters a retail store. Also comparing Irish food prices with other EU countries.

## Datasets
| Dataset | Source | Content |
|---|---|---|
| Eurostat HICP | Eurostat (API) | Food price indices for Ireland, Belgium, France and Germany |
| CPM12 | CSO | Irish retail food prices (not an index) |
| AHM05 | CSO | Irish agricultural (farm gate) price indices |

## Pipeline

1. Each dataset has its own Extract Transform Load (ETL) pipeline in 'pipelines\'.
2. The cleaned data is loaded in postgresSQL (database name is 'food') with 3 tables storing the clean data 'hicp_food' stores eurostat data while 'ahm05_clean' and 'consumer_food_price' stores farm and retail data respectively
3. 'category_map.sql' is the mapping table used for joining the 3 tables via 'join_category.sql'. The join is based upon category and month.
4. A streamlit dashboard is created which will read data from the postgeSQL.
5. 'figures\' sotres the charts in the dashboard as ong files

## CPM12 Pipeline

1. Extracted CSV files from CSO and imported 13,604 records into a MongoDB database using Python and PyMongo libraries.
2. Data cleaning and transformation using PySpark from January 2020 till September 2026.
3. Extracted product name, quantity and unit using regular expression and categorized 61 products into 10 groups.
4. Computed 2020-based price index and month-on-month percentage change with Spark SQL.
5. Verified 4,941 records and 13 columns, stored in the Parquet file format and imported to the PostgreSQL database via Spark JDBC.
6. Analysed and visualised using Pandas and Plotly.

## Project structure

```
PROJECT/
  __init__.py                 runs everything
  .env                        to store confidential variables
  requirements.txt            contains all the dependencies needed to run the project
  Datasets/
    Raw/                      raw data storage
    Processed/                processed data storage
  Pipelines/
    eurostat_pipeline/        data_ingestion, data_transformation, data_load
    ahm05_pipeline/           data_ingestion, data_transformation, data_load
    cpm12_pipeline/           data_ingestion, data_transformation (notebook), data_load
  Sql_scripts/                database, table, category_map and join_category scripts
  visualizations/
    app.py                    Streamlit dashboard
  figures/                    saved charts
```


## Setup
1. Create a virtual envirnoment
2. run 'pip install -r requirements.txt' to install all the dependences 
3. Ensure that PostgreSQl and MongoDB are setup and running
4. Create a file named `.env` in the project folder:
        ```
        PG_HOST=localhost
        PG_PORT=5432
        PG_DB=food
        PG_USER=your_user
        PG_PASSWORD=your_password
        MONGODB_URL=mongodb://localhost:27017/
        API_KEY= <eurostat url>
        ```
5. run 'python3 `__init__.py`' to get the dashboards. This will create the data bases handle the ETL for all the data and create dashboards. 

## Exit
To stop the dasboard press 'control + c' on terminal
