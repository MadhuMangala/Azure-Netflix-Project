# Databricks notebook source
def collect_list_of_folders():
    items_of_files = dbutils.fs.ls(f'{dbutils.secrets.get(scope = "storage_layer",key = "p2-storage")}/N_LZ')
    folder_collection = []
    for item in items_of_files:
        folder_name = item.name[:-1]
        folder_collection.append(folder_name)
    return folder_collection

# COMMAND ----------

# filtering the rows bsed on the water_mark_Value.
def filter_dim_df(dim_df,table_name):
    dt = spark.sql(f"""  select * from p2_catelog.watermark_schema.watermark_table where table_name = '{table_name}' """)
    water_mark_value = dt.select('water_mark_value').collect()[0]['water_mark_value']
    water_mark_column_name = dt.select('water_mark_column_name').collect()[0]['water_mark_column_name']
    final_df = dim_df.filter(dim_df[f'{water_mark_column_name}'] >= water_mark_value)
    return final_df,water_mark_column_name
    # dim_df = dim_df.filter(dim_df.water_mark_value >= dim_df.water_mark_column_name)
    # return dim_df

# COMMAND ----------

from pyspark.sql.functions import col, max as spark_max

def update_water_mark_table(df, table_name, water_mark_column_name):
    # Get max value of the watermark column
    max_date_from_df = df.agg(spark_max(col(water_mark_column_name))).first()[0]
    
    # Update watermark table
    spark.sql(f"""
        UPDATE p2_catelog.watermark_schema.watermark_table 
        SET water_mark_value = '{max_date_from_df}'
        WHERE table_name = '{table_name}'
    """)
    
    return max_date_from_df



# COMMAND ----------

from pyspark.sql.functions import current_timestamp, date_format
def get_day_name():
    current_day_is = (spark.range(1).withColumn("current_time", current_timestamp()) \
                   .withColumn("day_name", date_format("current_time", "EEEE")).select('day_name').collect()[0]['day_name'])

    return current_day_is