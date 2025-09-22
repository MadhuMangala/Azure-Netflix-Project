# Databricks notebook source
# MAGIC %run /Workspace/Users/mangala.madhu@dxc.com/project_two/common_functions/01_common_config

# COMMAND ----------

shows_df = spark.read.format("parquet").option('header','True').load(f"{dbutils.secrets.get(scope='storage_layer', key='p2-storage')}/N_bronze/netflix_shows/")
 

# COMMAND ----------

# MAGIC %md
# MAGIC #### filter the rows based on the water mark table

# COMMAND ----------

(dim_df,water_mark_column_name) = filter_dim_df(shows_df,'netflix_shows')


# COMMAND ----------

# MAGIC %md
# MAGIC #### null value treatment

# COMMAND ----------

dim_df = dim_df.fillna({'duration_minutes' : 0,'duration_seasons':1}).dropDuplicates()


# COMMAND ----------

from pyspark.sql.functions import col,when
dim_df = dim_df.select(
    col('duration_minutes').cast('int'),
    col('duration_seasons').cast('int'),
    col('type'),
    col('title'),
    col('date_added').cast('date'),
    col('release_year').cast('int'),
    col('rating'),
    col('description'),
    col('show_id').cast('int')
)

# COMMAND ----------

dim_df.cache()

# COMMAND ----------

dim_df = dim_df.withColumn('type_flag', when(col('type') == 'Movie', 1).otherwise(0))


# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import dense_rank, col

# Define the window specification
window_schema = Window.orderBy(col('duration_minutes').desc())

# Apply dense_rank and show the result
dim_df = dim_df.withColumn('duration_rank', dense_rank().over(window_schema))


# COMMAND ----------

# MAGIC %md
# MAGIC #### wrting the data intodestination

# COMMAND ----------

dim_df.write.format('delta').mode('overwrite').save(f"{dbutils.secrets.get(scope='storage_layer', key='p2-storage')}/N_silver/netflix_shows/")

# COMMAND ----------

# MAGIC %md
# MAGIC #### update the water mark_table

# COMMAND ----------

update_water_mark_table(dim_df,'netflix_shows',water_mark_column_name)