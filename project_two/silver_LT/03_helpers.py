# Databricks notebook source
# MAGIC %run /Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/01_dim_tables_trnsforms

# COMMAND ----------

# MAGIC %run /Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/02_fact_tables_trnsforms

# COMMAND ----------

# try:
#     dbutils.notebook.run('/Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/01_dim_tables_trnsforms', 600)
# except Exception as e:
#     print("Notebook 1 failed:", str(e))

# try:
#     dbutils.notebook.run('/Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/02_fact_tables_trnsforms', 0)
# except Exception as e:
#     print("Notebook 2 failed:", str(e))


# COMMAND ----------

dbutils.notebook.exit("notebooks calling finish !")

# COMMAND ----------

# from datetime import datetime
# import os

# # Define flag path in DBFS
# flag_path = "dbfs:/tmp/silver_layer_first_run_flag"

# # Get current day
# current_day_is = datetime.today().strftime('%A')  # e.g., 'Sunday'

# # Check if it's the first run by seeing if the flag file exists
# first_run = not os.path.exists("/dbfs/tmp/silver_layer_first_run_flag")

# if first_run:
#     # First run: always run both
#     dbutils.notebook.run('/Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/01_dim_tables_trnsforms', 0)
#     dbutils.notebook.run('/Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/02_fact_tables_trnsforms', 0)
    
#     # Create the flag file to mark first run is done
#     with open("/dbfs/tmp/silver_layer_first_run_flag", "w") as f:
#         f.write("first run completed")
# else:
#     # Not first run
#     if current_day_is == 'Sunday':
#         dbutils.notebook.run('/Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/01_dim_tables_trnsforms', 0)
#         dbutils.notebook.run('/Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/02_fact_tables_trnsforms', 0)
#     else:
#         dbutils.notebook.run('/Workspace/Users/mangala.madhu@dxc.com/project_two/silver_LT/02_fact_tables_trnsforms', 0)

# dbutils.notebook.exit("Success from silver layer")


# COMMAND ----------

# def create_water_mark_table_schema():
#     spark.sql(''' create schema if  not exists p2_catelog.watermark_schema''')
            

# COMMAND ----------

# def create_water_mark_table_data():
#     spark.sql('''
#               create table if not exists p2_catelog.watermark_schema.watermark_table(
#                   table_name string,
#                   water_mark_column_name string,
#                   water_mark_value date
#               )
              
#               ''')

# COMMAND ----------

# create_water_mark_table_schema()
# create_water_mark_table_data()

# COMMAND ----------

# spark.sql('''
#           insert into p2_catelog.watermark_schema.watermark_table
#           values
#           ('netflix_cast','last_modified_date','1800-01-01'),
#           ('netflix_category','last_modified_date','1800-01-01'),
#           ('netflix_countries','last_modified_date','1800-01-01'),
#           ('netflix_directors','last_modified_date','1800-01-01'),
#           ('netflix_shows','date_added','1800-01-01')
#           ''')


# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from p2_catelog.watermark_schema.watermark_table;
# MAGIC -- update p2_catelog.watermark_schema.watermark_table set water_mark_value = '1800-01-01'