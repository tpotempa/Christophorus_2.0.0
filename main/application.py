# Projekt: Christophorus.
# Wersja: 2.0.0.
# Autor: Tomasz Potempa.

'''
Droga: S7 [Gdynia - Rabka-Zdrój]
Opis: Tunel pod Luboniem Małym
Start: s7_721+870
Koniec: s7_723+930
L = 2060 m
Ograniczenie prędkości: 100 km/h
'''

# Konfiguracja projektu z importowaniem wymaganych bibliotek
import os
import time
import findspark
import stream
import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.streaming import DataStreamReader, StreamingQuery
from delta import *
from datetime import timedelta, datetime
import dbutils
from pyspark.sql.functions import *
from time import sleep
from random import random, randint, choice
from displayfunction import display

os.environ['JAVA_HOME'] = '/usr/lib/jvm/java-21-openjdk-amd64'
findspark.init("/opt/spark")
s7_distance = 2060

# Tworzenie sesji z zewnętrznym Apache Spark
session = SparkSession.builder \
    .master("local[*]") \
    .appName("Christophorus") \
    .config("spark.sql.shuffle.partitions", "50") \
    .getOrCreate()

# Tworzenie bazy danych
def init_db(session: SparkSession) -> str:
    # Warunkowe usunięcie bazy danych himalaya.
    session.sql("DROP DATABASE IF EXISTS radar CASCADE")
    # Warunkowe utworzenie bazy danych himalaya.
    session.sql("CREATE DATABASE IF NOT EXISTS radar")
    # Wskazanie bieżącej bazy danych w ramach sesji
    session.sql("USE radar")

    return session.catalog.currentDatabase()

# Tworzenie strumienia pojazdów wjeżdżających
def start_stream_entry_cars(watermarks: BooleanType = False) -> StreamingQuery:
    # Pseudolosowe generowanie strumienia samochodów wjeżdżających
    s7_721_870_entry = stream.get_entering_cars(session)
    # Uruchomienie strumienia samochodów wjeżdżających z zapisem do pamięci
    if(not watermarks):
        s7_721_870_entry_query = stream.get_cars(s7_721_870_entry, "s7_721_870_entry_table")
    else:
        s7_721_870_entry_query = stream.get_cars(
            s7_721_870_entry
            .selectExpr("*")
            .withWatermark("entry_time", "180 seconds"),
            "s7_721_870_entry_table"
        )

    return s7_721_870_entry_query

# Tworzenie strumienia pojazdów wyjeżdżających
def start_stream_exit_cars(watermarks: BooleanType = False) -> StreamingQuery:
    # Pseudolosowe generowanie strumienia samochodów wyjeżdżających
    s7_723_930_exit = stream.get_exiting_cars(session)
    # Uruchomienie strumienia samochodów wyjeżdżających z zapisem do pamięci
    if(not watermarks):
        s7_723_930_exit_query = stream.get_cars(s7_723_930_exit, "s7_723_930_exit_table")
    else:
        s7_723_930_exit_query = stream.get_cars(
            s7_723_930_exit
            .selectExpr("*")
            .withWatermark("exit_time", "180 seconds"),
            "s7_723_930_exit_table"
        )

    return s7_723_930_exit_query

# Tworzenie złączenia wewnętrznego strumieni
def join_streams_inner() -> StreamingQuery:
    # Pseudolosowe generowanie strumienia samochodów wjeżdżających
    s7_721_870_entry = stream.get_entering_cars(session)
    # Pseudolosowe generowanie strumienia samochodów wyjeżdżających
    s7_723_930_exit = stream.get_exiting_cars(session)

    s7 = (
        s7_721_870_entry
        .join(
            s7_723_930_exit,
            on="car",
            how="inner"
        )
        .withColumn("speed", F.round(s7_distance * 3.6 / F.timestamp_diff("second", s7_721_870_entry.entry_time, s7_723_930_exit.exit_time), 2))
    )

    # Uruchomienie strumienia samochodów z zapisem do pamięci
    s7_streaming_query = stream.get_cars(s7, "s7_table")

    return s7_streaming_query


# Tworzenie złączenia wewnętrznego strumieni ze znacznikami czasu
def join_streams_inner_watermarks() -> StreamingQuery:

    # Pseudolosowe generowanie strumienia samochodów wjeżdżających ze znacznikami czasu
    s7_721_870_entry_watermark = (stream.get_entering_cars(session)
                                  .selectExpr("*")
                                  .withWatermark("entry_time", "180 seconds")
                                  )

    # Pseudolosowe generowanie strumienia samochodów wyjeżdżających ze znacznikami czasu
    s7_723_930_exit_watermark = (stream.get_exiting_cars(session)
                                  .selectExpr("*")
                                  .withWatermark("exit_time", "180 seconds")
                                  )

    s7_watermark = (
        s7_721_870_entry_watermark.alias("entry")
        .join(
            s7_723_930_exit_watermark.alias("exit"),
            on=F.expr("""
                    entry.car = exit.car AND
                    exit.exit_time >= entry.entry_time AND
                    exit.exit_time <= entry.entry_time + interval 74 seconds
            """),
            how="inner"
        )
        .withColumn("speed", F.round(s7_distance*3.6/F.timestamp_diff("second", s7_721_870_entry_watermark.entry_time, s7_723_930_exit_watermark.exit_time), 2))
    )
    # Uruchomienie strumienia samochodów z zapisem do pamięci
    s7_watermark_streaming_query = stream.get_cars(s7_watermark, "s7_watermarks_table")

    return s7_watermark_streaming_query



if __name__ == "__main__":

    current_db = init_db(session);
    print(f"\nCurrent database: {current_db}")

    choice = 'INNER'

    match choice:
        case 'STREAMS':
            start_stream_entry_cars()
            start_stream_exit_cars()
        case 'STREAMS_WATERMARKS':
            start_stream_entry_cars(True)
            start_stream_exit_cars(True)
        case 'INNER':
            join_streams_inner()
        case 'INNER_WATERMARKS':
            join_streams_inner_watermarks()

    try:
        while True:
            active_streams = session.streams.active
            print(f"\nActive streams: {len(active_streams)}")
            for stream in active_streams:
                print(f"  - {stream.name}: Running={stream.isActive}, "
                      f"Last Progress: {stream.lastProgress['timestamp'] if stream.lastProgress else 'N/A'} / {stream.id}")

            tables = session.catalog.listTables(dbName="radar")
            for table in tables:
                try:
                    print(f"{table.name:<30}")
                    session.sql(f"SELECT * FROM {table.name}").show(truncate=False)
                except Exception as e:
                    print(f"{table.name:<30} | ERROR: {str(e)[0:50]}...")

            time.sleep(10)

    except KeyboardInterrupt:
        print("\nStopping all streams.")

        for stream in session.streams.active:
            stream.stop()
            print("All streams stopped.")

    session.streams.awaitAnyTermination()





'''
# Zapis strumienia danych w formacie PARQUET

s7_watermark_streaming_query = (
    s7_watermark
    .writeStream
    .format("parquet")
    .outputMode("append")
    .outputMode("append")
    .queryName("s7_watermark")
    .option("checkpointLocation", get_checkpoint_location(session) + "events/" + datetime.now().strftime("%Y-%m-%d_%H:%M:%S"))
    .start()
)

if not s7_watermark_streaming_query.awaitTermination(timeout=120):
    session.sql("SELECT * FROM s7_watermark").show(truncate=False, n=100)
    session.sql("SELECT COUNT(*) FROM s7_watermark").show(truncate=False)
    s7_watermark_streaming_query.stop()
'''