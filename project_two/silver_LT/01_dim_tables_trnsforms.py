# Databricks notebook source
# MAGIC %run /Workspace/Users/mangala.madhu@dxc.com/project_two/common_functions/01_common_config

# COMMAND ----------

# MAGIC %run /Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/02_dim_schemas

# COMMAND ----------

def reading_silver_layer_data():
    collect_item =  collect_list_of_folders()
    print("folders are :- ",collect_item)
    for item in collect_item:
        if(item != 'netflix_shows'):
            dim_df = spark.read.format("parquet").option('header','True').load(f"{dbutils.secrets.get(scope='storage_layer', key='p2-storage')}/N_bronze/{item}/")
            (dim_df_final,water_mark_column_name) = filter_dim_df(dim_df,item)
            if(dim_df_final.count() == 0):
                print(f"Data is not available for {item} in silver layer today")
            else:
                final_df = selected_dim_dy(dim_df_final)
                final_df.write.format("delta").mode("overwrite").save(f"{dbutils.secrets.get(scope='storage_layer', key='p2-storage')}/N_silver/{item}/")
                #update_water_column 
                update_water_mark_table(final_df,item,water_mark_column_name)
                print(f"Data is written to {item} in silver layer today")


# COMMAND ----------

reading_silver_layer_data()