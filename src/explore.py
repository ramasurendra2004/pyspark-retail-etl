
from pyspark.sql import SparkSession
def explore_dataframe(df, dataframe_name):

    print("=" * 60)
    print(f"Exploring {dataframe_name} DataFrame")
    print("=" * 60)

    df.show(5)

    print("\nSchema:")
    df.printSchema()

    print("\nColumns:")
    print(df.columns)

    print("\nNumber of Columns:")
    print(len(df.columns))

    print("\nNumber of Rows:")
    print(df.count())

    print("\nDataFrame Type:")
    print(type(df))

    print("=" * 60)
    
def count_null_values(df, column_name):
    return df.filter(df[column_name].isNull()).count()

def count_duplicate_values(df, column_name):
    return (
        df.groupBy(column_name)
          .count()
          .filter("count > 1")
          .count()
    )