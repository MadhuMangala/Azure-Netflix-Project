# Databricks notebook source
# MAGIC %run /Workspace/Users/mangala.madhu@dxc.com/project_two/common_functions/01_common_config

# COMMAND ----------

from pyspark.sql.functions import col
def selected_dim_dy(dim_df):
    selected_columns = [col for col in dim_df.columns if col != '_rescued_data']
    for item in dim_df.columns:
          #filter rows based on watermark_date
        if item.endswith('date'):
            dim_df = dim_df.withColumn(item,col(item).cast('date'))
        if item.endswith('id'):
            dim_df = dim_df.withColumn(item,col(item).cast('int'))
    return dim_df.select(selected_columns)

# COMMAND ----------

