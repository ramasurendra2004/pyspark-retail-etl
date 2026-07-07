from pyspark.sql import SparkSession
def extract_csv(spark, file_path):
    df = spark.read.csv(file_path, header=True, inferSchema=True)
    return df
