# Databricks notebook source
# MAGIC %run /Workspace/Users/mangala.madhu@dxc.com/project_two/common_functions/01_common_config

# COMMAND ----------

dim_array = [
    {
    'destination':'dim_cast',
    'source':'netflix_cast',
    'matching':{'cast','show_id'}
    },
     {
    'destination':'dim_category',
    'source':'netflix_category',
    'matching':{'show_id','listed_in'}
    },
      {
    'destination':'dim_countried',
    'source':'netflix_countries',
    'matching':{'country','show_id'}
    },
    {
    'destination':'dim_directors',
    'source':'netflix_directors',
    'matching':{'director','show_id'}
    },
    {
    'destination':'fact_shows',
    'source':'netflix_shows',
    'matching':{'type','title','date_added','release_year','show_id'}
    }
    ]



# COMMAND ----------

# MAGIC %md
# MAGIC #### read the data from the source

# COMMAND ----------

def call_merge_fn(df,destination,match_obj):
    df.createOrReplaceTempView('tmp')
    # matching condition
    create_matching_cond =' AND '.join([f't.{item} = s.{item}' for item in match_obj])
    # prepare the update set
    set_clauses = ' , '.join([f't.{col} = s.{col}' for col in df.columns])
    insert_cols = ' , '.join(df.columns)
    insert_values = [f's.{val}' for val in df.columns]

    # updateing the tables
    spark.sql(f"""
    MERGE INTO p2_catelog.gold.{destination} t
    USING tmp s
    ON {create_matching_cond}
    WHEN MATCHED THEN
      UPDATE SET {set_clauses}
    WHEN NOT MATCHED
      THEN INSERT ({insert_cols}) VALUES ({','.join(insert_values)})
    """)
    spark.sql("drop view if exists tmp")

# COMMAND ----------

path =  f"{dbutils.secrets.get(scope='storage_layer', key='p2-storage')}/N_silver"

# COMMAND ----------

def push_data_into_destination(dim_array):
    for item in dim_array:
        try:
            df = spark.read.format('delta').option('header','true').load(f"{path}/{item['source']}/")
            if(df.count() == 0):
                print(f'no data in the source file {item["source"]}')
            else:
                call_merge_fn(df,item['destination'],item['matching'])
                print(f'data has been updated int {item["destination"]}')
        except Exception as e:
                print(e)
                print(f'error occured while updating {item["destination"]}')

# COMMAND ----------

#dim_array = ['netflix_cast']
push_data_into_destination(dim_array)