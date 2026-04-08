import os
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, datediff, to_date, collect_set, sum as _sum, collect_list

def load_config():
    with open("config/pipeline_config.yaml", "r") as f:
        return yaml.safe_load(f)

def process_silver():
    spark = SparkSession.builder.appName("WC2026_Silver_Layer").getOrCreate()
    os.makedirs("output/silver", exist_ok=True)

    config = load_config()

    print("Loading Bronze Data...")
    fans_df = spark.read.parquet("output/bronze/fans").dropDuplicates(["fan_id"]).drop("ingested_at", "source_file")
    tickets_df = spark.read.parquet("output/bronze/ticket_purchases").dropDuplicates(["ticket_id"]).filter(col("price") > 0)
    venue_visits_df = spark.read.parquet("output/bronze/venue_visits").dropDuplicates(["visit_id"])
    transit_usage_df = spark.read.parquet("output/bronze/transit_usage").dropDuplicates(["transit_id"])
    merchant_spending_df = spark.read.parquet("output/bronze/merchant_spending").dropDuplicates(["spend_id"])

    # Load matches from config
    matches = config.get("vancouver_matches", [])
    matches_data = []
    for m in matches:
        matches_data.append((m["match_id"], m["date"], m["stage"], m["home_team"], m["away_team"]))
    
    matches_df = spark.createDataFrame(matches_data, ["match_id", "match_date", "competition_stage", "home_team", "away_team"])
    matches_df = matches_df.withColumn("match_date", to_date(col("match_date")))

    # Load base camps from config
    base_camps = config.get("team_base_camps", [])
    camps_data = []
    for c in base_camps:
        camps_data.append((c["team"], c["travel_type"]))
    camps_df = spark.createDataFrame(camps_data, ["team", "fan_travel_type"])

    print("Processing Enriched Tickets...")
    
    # Format dates
    tickets_df = tickets_df.withColumn("purchase_date", to_date(col("purchase_date")))
    
    # 1. Join tickets with matches
    enriched_tickets = tickets_df.join(matches_df, on="match_id", how="left")
    
    # 2. Join with fans
    enriched_tickets = enriched_tickets.join(fans_df, on="fan_id", how="left")
    
    # 3. Join with base camps
    enriched_tickets = enriched_tickets.join(camps_df, enriched_tickets.nationality == camps_df.team, how="left")
    enriched_tickets = enriched_tickets.drop("team")

    # Derived Fields
    enriched_tickets = enriched_tickets.withColumn("days_before_match", datediff(col("match_date"), col("purchase_date")))
    enriched_tickets = enriched_tickets.withColumn("is_home_fan", (col("nationality") == col("home_team")) | (col("nationality") == col("away_team")))
    
    enriched_tickets = enriched_tickets.withColumn(
        "age_group",
        when(col("age") <= 25, "18-25")
        .when((col("age") > 25) & (col("age") <= 35), "26-35")
        .when((col("age") > 35) & (col("age") <= 50), "36-50")
        .otherwise("51+")
    )

    enriched_tickets = enriched_tickets.withColumn(
        "match_importance",
        when(col("competition_stage").contains("Group"), "Group")
        .when(col("competition_stage").contains("32"), "Round_of_32")
        .when(col("competition_stage").contains("16"), "Round_of_16")
        .otherwise("Unknown")
    )

    print("Writing enriched_tickets to Silver...")
    enriched_tickets.write.parquet("output/silver/enriched_tickets", mode="overwrite")

    print("Processing Fan Journeys...")
    
    # Convert string dates to DateType for aggregation
    venue_visits_df = venue_visits_df.withColumn("date", to_date(col("visit_date")))
    transit_usage_df = transit_usage_df.withColumn("date", to_date(col("date")))
    merchant_spending_df = merchant_spending_df.withColumn("date", to_date(col("date")))

    # Venue aggregated per fan per day
    venues_agg = venue_visits_df.groupBy("fan_id", "date").agg(
        collect_set("venue").alias("venues_visited"),
        collect_list("activities").alias("activities_list")
    )

    # Transit aggregated per fan per day
    transit_agg = transit_usage_df.groupBy("fan_id", "date").agg(
        collect_set("mode").alias("transit_modes")
    )

    # Spending aggregated per fan per day
    spending_agg = merchant_spending_df.groupBy("fan_id", "date").agg(
        _sum("amount").alias("total_spending")
    )

    # Join aggregations together
    fan_journeys = venues_agg.join(transit_agg, on=["fan_id", "date"], how="outer") \
                             .join(spending_agg, on=["fan_id", "date"], how="outer")

    print("Writing fan_journeys to Silver...")
    fan_journeys.write.parquet("output/silver/fan_journeys", mode="overwrite")

    print("Silver layer processing complete.")
    spark.stop()

if __name__ == "__main__":
    process_silver()
