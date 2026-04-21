!apt-get install -y openjdk-8-jdk-headless > /dev/null 2>&1
!pip install pyspark==3.3.4 findspark --quiet --force-reinstall

import os
os.environ.pop("SPARK_HOME", None)
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-8-openjdk-amd64"

import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = SparkSession.builder \
    .appName("ShanghaiCarbon_Clean") \
    .master("local[*]") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.memory", "2g") \
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.2") \
    .getOrCreate()

print("Spark 3.3.4 Starts successfully!")

MONGO_URI = "mongodb+srv://Yoloise:Groupproject2630pw@groupproject.ft5usfu.mongodb.net/"
DB_NAME = "cityCarbon"

df = spark.read \
    .format("mongo") \
    .option("uri", MONGO_URI) \
    .option("database", DB_NAME) \
    .option("collection", "ShanghaiCarbon") \
    .load() \
    .drop("_id")

print(f"The data reading was successful.The amount of data: {df.count()}")
print("The real field names in MongoDB: ")
df.printSchema()

clean_df = df \
    .na.drop() \
    .distinct() \
    .withColumn("city", trim(col("city"))) \
    .filter(col("Aviation__ktCO2_per_day") > 0) \
    .filter(col("Ground_Transport_ktCO2_per_day") > 0) \
    .filter(col("Industry_ktCO2_per_day") > 0) \
    .filter(col("Power_ktCO2_per_day") > 0) \
    .filter(col("Residential_ktCO2_per_day") > 0)

print(f"Cleaning completed. Remaining data volume: {clean_df.count()}")

clean_df.coalesce(1).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv("/content/shanghai_carbon_clean_temp")

!mv /content/shanghai_carbon_clean_temp/*.csv /content/ShanghaiCarbon_Clean.csv
!rm -rf /content/shanghai_carbon_clean_temp
print("The CSV file has been generated: ShanghaiCarbon_Clean.csv")

clean_df.write \
    .format("mongo") \
    .mode("overwrite") \
    .option("uri", MONGO_URI) \
    .option("database", DB_NAME) \
    .option("collection", "ShanghaiCarbon_Clean") \
    .save()

print("The data has been written to a new MongoDB collection: ShanghaiCarbon_Clean")

print("\n===== Preview of data after cleaning =====")
clean_df.show(5)

spark.stop()