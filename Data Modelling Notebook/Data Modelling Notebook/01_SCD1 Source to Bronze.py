# Databricks notebook source
# DBTITLE 1,Helper: List available schemas and volumes
# Databricks notebook source
from pyspark.sql.functions import current_timestamp

# Configuration
source_path = "/Volumes/data_modelling_demo/source/demo_volume/scd1/input_files/"
target_table = "data_modelling_demo.bronze.scd1"
checkpoint_path = "/Volumes/data_modelling_demo/source/demo_volume/scd1/checkpoints/"
schema_location = "/Volumes/data_modelling_demo/source/demo_volume/scd1/schema/"

# Read CSV files using Auto Loader in batch mode
df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", schema_location)  # Required for Auto Loader
    .option("header", "true")
    .option("inferSchema", "true")
    .load(source_path)
    .withColumn("insert_timestamp", current_timestamp())
)

# Write to bronze table using batch mode (trigger availableNow)
query = (df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable(target_table)
)

# Wait for the batch to complete
query.awaitTermination()

print(f"✓ Data loaded successfully to {target_table}")



# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) as total_rows FROM data_modelling_demo.bronze.scd1;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from data_modelling_demo.bronze.scd1 limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from data_modelling_demo.bronze.scd1 where insert_timestamp in('2026-05-31T09:47:54.777+00:00',
# MAGIC '2026-05-31T09:47:54.777+00:00',
# MAGIC '2026-05-31T09:47:54.777+00:00')

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Insert new records
# MAGIC %sql
# MAGIC INSERT INTO data_modelling_demo.bronze.scd1 
# MAGIC   (customer_id, first_name, email, city, registration_date, last_updated_ts, _rescued_data, insert_timestamp)
# MAGIC VALUES 
# MAGIC   ('C001', 'john', 'john.smith@gmail.com', 'chicago', '10-Jan-2024', '2024-02-01 09:30:00', NULL, current_timestamp()),
# MAGIC   ('C002', 'alice', 'alice123@gmail.com', 'boston', '11-Jan-2024', '2024-02-01 10:45:00', NULL, current_timestamp()),
# MAGIC   ('C006', 'emma', 'emma.thomas@gmail.com', 'san francisco', '01-Feb-2024', '2024-02-01 11:15:00', NULL, current_timestamp())

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from data_modelling_demo.bronze.scd1 limit 10

# COMMAND ----------

