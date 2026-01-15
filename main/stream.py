import pyspark.sql.functions as F
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.streaming import DataStreamReader, StreamingQuery
from random import random, randint
from pyspark.sql.types import *

# Utworzenie funkcji zwracającej strumień danych (ang. data stream) generowanych pseudolosowo.
def get_entering_cars(session: SparkSession) -> DataStreamReader:
    cars_stream_df = (
        session
            .readStream
            .format("rate")
            .option("rowsPerSecond", "1")
            .option("numPartitions", "1")
            .load()
            .withColumn("car", F.concat(F.lit("KTA"), F.lit("0"), F.floor(F.rand()*10).cast("string"), F.floor(F.rand()*10).cast("string"), F.floor(F.rand()*10).cast("string")))
            .selectExpr("value AS id", "timestamp AS entry_time", "car")
    )
    return cars_stream_df


# Utworzenie funkcji zwracającej strumień danych (ang. data stream) generowanych pseudolosowo.
def get_exiting_cars(session: SparkSession) -> DataStreamReader:
    cars_stream_df = (
        session
            .readStream
            .format("rate")
            .option("rowsPerSecond", "1")
            .option("numPartitions", "1")
            .load()
            .where((F.rand() * 100).cast("integer") < 75)
            .withColumn("timestamp", F.col("timestamp") + 1.5*F.expr("interval 74 seconds"))
            .withColumn("car", F.concat(F.lit("KTA"), F.lit("0"), F.floor(F.rand()*10).cast("string"), F.floor(F.rand()*10).cast("string"), F.floor(F.rand()*10).cast("string")))
            .selectExpr("value AS id", "timestamp AS exit_time", "car")
    )
    return cars_stream_df


# Tworzenie funkcji zwracającej zapytanie przetwarzające strumień danych (ang. streaming query) z zapisem do pamięci.
def get_cars(cars_stream_df: DataStreamReader, query_name: StringType) -> StreamingQuery:
    cars_stream_query = (
        cars_stream_df
            .writeStream
            .format("memory")
            .queryName(query_name)
            .option("truncate", False)
            #.option("checkpointLocation", get_checkpoint_location(session) + "events/" + datetime.now().strftime("%Y-%m-%d_%H:%M:%S"))
            .trigger(processingTime="5 seconds")
            .outputMode("append")
            .start()
    )
    return cars_stream_query