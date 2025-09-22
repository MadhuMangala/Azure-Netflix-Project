# Databricks notebook source
# MAGIC %run /Workspace/Users/mangala.madhu@dxc.com/project_two/common_functions/01_common_config

# COMMAND ----------

# MAGIC %md
# MAGIC #### read the lanidng zone and dump into bronze layer

# COMMAND ----------

def read_landing_zone_data(folder_name):
    storage_path = dbutils.secrets.get(scope="storage_layer", key="p2-storage")
    df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option(
                "cloudFiles.schemaLocation",
                f"{storage_path}/N_catelog_information/schema/{folder_name}"
            )
            .option("header", "true")
            .load(f"{storage_path}/N_LZ/{folder_name}")
        )
    return df
    

# COMMAND ----------

def writting_data_into_bronze_layer(df,folder_name):
    storage_path = dbutils.secrets.get(scope="storage_layer", key="p2-storage")
    (df.writeStream.format("parquet")
     .option("checkpointLocation", f"{storage_path}/N_catelog_information/checks/{folder_name}")
     .outputMode("append")
     .trigger(availableNow=True)
     .start(f"{storage_path}/N_bronze/{folder_name}/")
    )


# COMMAND ----------

def read_write_into_bronze_layer():
    lt = collect_list_of_folders()
    for element in lt:
        try:
            read_df = read_landing_zone_data(element)
            write_df = writting_data_into_bronze_layer(read_df,element)
            print(f'Reading and writing operation was completed :- {element}')
        except Exception as e:
            print("Error is :- ",e)

# COMMAND ----------

read_write_into_bronze_layer()