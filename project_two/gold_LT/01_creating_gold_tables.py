# Databricks notebook source
def create_schema_gold():
    spark.sql('''
              create schema if not exists p2_catelog.gold
    ''')
create_schema_gold()

# COMMAND ----------

path = f"{dbutils.secrets.get(scope='storage_layer', key='p2-storage')}/N_gold"


# COMMAND ----------

def netflix_cast(path):
    spark.sql(f"""            
        CREATE EXTERNAL TABLE IF NOT EXISTS p2_catelog.gold.dim_cast
        (
            cast STRING,
            show_id INTEGER,
            cast_id INTEGER,
           last_modified_date DATE 
        )
        USING DELTA
        LOCATION '{path}/dim_tables/dim_cast/'
    """)


# COMMAND ----------

def netflix_category(path):
    spark.sql(f"""            
        CREATE EXTERNAL TABLE IF NOT EXISTS p2_catelog.gold.dim_category
        (
            listed_in STRING,
            show_id INTEGER,
            categoty_id INTEGER,
            last_modified_date DATE 
        )
        USING DELTA
        LOCATION '{path}/dim_tables/dim_category/'
    """)

# COMMAND ----------

def netflix_countries(path):
    spark.sql(f"""            
        CREATE EXTERNAL TABLE IF NOT EXISTS p2_catelog.gold.dim_countried
        (
            country STRING,
            show_id INTEGER,
            cnt_id INTEGER,
            last_modified_date DATE 
        )
        USING DELTA
        LOCATION '{path}/dim_tables/dim_countried/'
    """)

# COMMAND ----------

def netflix_directors(path):
    spark.sql(f"""            
        CREATE EXTERNAL TABLE IF NOT EXISTS p2_catelog.gold.dim_directors
        (
            director STRING,
            show_id INTEGER,
            drt_id INTEGER,
            last_modified_date DATE 
        )
        USING DELTA
        LOCATION '{path}/dim_tables/dim_directors/'
    """)

# COMMAND ----------

def netflix_shows(path):
    spark.sql(f"""            
        CREATE EXTERNAL TABLE IF NOT EXISTS p2_catelog.gold.fact_shows
        (
            
            duration_minutes INTEGER,
            duration_seasons INTEGER,
            type STRING,
            title STRING,
            date_added DATE,
            release_year INTEGER,
            rating STRING,
            description STRING,
            show_id INTEGER,
            type_flag INTEGER,
            duration_rank INTEGER
        )
        USING DELTA
        LOCATION '{path}/fact_table/fact_shows/'
    """)

# COMMAND ----------

netflix_cast(path)
netflix_category(path)
netflix_countries(path)
netflix_directors(path)
netflix_shows(path)

# COMMAND ----------

# lt = spark.sql(''' show tables in p2_catelog.gold  ''').select('tableName').collect()
# for i in lt:
#     spark.sql(f''' drop table p2_catelog.gold.{i[0]} ''')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- drop table p2_catelog.gold.dim_cast

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables in p2_catelog.gold

# COMMAND ----------

