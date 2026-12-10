
import sys
from pyspark.sql import SparkSession, functions as F

VALID_EVENTS = ["goal", "assist", "yellow_card", "red_card"]


def load_events(spark, path):
    # matches_stream.json عبارة عن JSON array على أكتر من سطر -> لازم multiLine
    return spark.read.option("multiLine", True).json(path)


def prepare(df):
    return (
        df.filter(F.col("match_id").isNotNull())
        .filter(F.col("event_type").isin(VALID_EVENTS))      # يتجاهل NS / 1H / HT / FT بتوع الـ live API
        .filter(F.col("team_side").isin("home", "away"))
        .dropDuplicates(["match_id", "minute", "event_type", "player"])  # الـ producer بيعيد إرسال نفس الـ events
        .withColumn(
            "team",
            F.when(F.col("team_side") == "home", F.col("home_team")).otherwise(F.col("away_team")),
        )
    )


def _count_if(event_type, alias):
    return F.sum(F.when(F.col("event_type") == event_type, 1).otherwise(0)).alias(alias)


# 1) Goals per match
def goals_per_match(df):
    return (
        df.filter(F.col("event_type") == "goal")
        .groupBy("match_id", "home_team", "away_team")
        .agg(F.count("*").alias("total_goals"))
    )


# 2) First half vs second half
def goals_by_half(df):
    return (
        df.filter(F.col("event_type") == "goal")
        .groupBy("match_id", "half")
        .agg(F.count("*").alias("goals"))
    )


# 3) Home vs away
def home_vs_away(df):
    return (
        df.filter(F.col("event_type") == "goal")
        .groupBy("team", "team_side")
        .agg(F.count("*").alias("goals"))
    )


# 4) Yellow & red cards
def cards(df):
    return (
        df.filter(F.col("event_type").isin("yellow_card", "red_card"))
        .groupBy("team", "player")
        .agg(_count_if("yellow_card", "yellow_cards"), _count_if("red_card", "red_cards"))
    )


# 5) Assists + team performance
def assists(df):
    return (
        df.filter(F.col("event_type") == "assist")
        .groupBy("team", "player")
        .agg(F.count("*").alias("assists"))
    )


def team_performance(df):
    return df.groupBy("team").agg(
        _count_if("goal", "goals"),
        _count_if("assist", "assists"),
        _count_if("yellow_card", "yellow_cards"),
        _count_if("red_card", "red_cards"),
    )


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "matches_stream.json"
    spark = SparkSession.builder.appName("football-analytics").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = prepare(load_events(spark, path))
    for name, fn in [
        ("Goals per match", goals_per_match),
        ("Goals by half", goals_by_half),
        ("Home vs away", home_vs_away),
        ("Cards", cards),
        ("Assists", assists),
        ("Team performance", team_performance),
    ]:
        print(f"\n=== {name} ===")
        fn(df).show(truncate=False)
