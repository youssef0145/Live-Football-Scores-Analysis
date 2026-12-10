import sqlite3
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from analytics import (
    prepare,
    goals_per_match,
    goals_by_half,
    home_vs_away,
    cards,
    assists,
    team_performance,
)

KAFKA_SERVERS = "localhost:9092"
KAFKA_TOPIC = "processed_football_events"
DB_PATH = "football_analytics.db"

schema = StructType([
    StructField("match_id", IntegerType(), True),
    StructField("timestamp", StringType(), True),
    StructField("league", StringType(), True),
    StructField("home_team", StringType(), True),
    StructField("away_team", StringType(), True),
    StructField("home_score", IntegerType(), True),
    StructField("away_score", IntegerType(), True),
    StructField("half", IntegerType(), True),
    StructField("minute", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("team_side", StringType(), True),
    StructField("player", StringType(), True),
])


def save_table(df, table_name):
    pdf = df.toPandas()
    if not pdf.empty:
        conn = sqlite3.connect(DB_PATH)
        pdf.to_sql(table_name, conn, if_exists="replace", index=False)
        conn.close()


def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    cleaned = prepare(batch_df)
    save_table(goals_per_match(cleaned), "goals_per_match")
    save_table(goals_by_half(cleaned), "goals_by_half")
    save_table(home_vs_away(cleaned), "home_vs_away")
    save_table(cards(cleaned), "cards")
    save_table(assists(cleaned), "assists")
    save_table(team_performance(cleaned), "team_performance")
    print(f"Batch {batch_id} saved.")


def main():
    spark = (
        SparkSession.builder
        .appName("LiveFootballStreaming")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_df = (
        raw_df
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(F.from_json(F.col("json_str"), schema).alias("data"))
        .select("data.*")
    )

    query = (
        parsed_df.writeStream
        .foreachBatch(process_batch)
        .outputMode("update")
        .start()
    )

    print("Streaming started...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
