import os
from pyspark.sql import SparkSession

def process_gold():
    spark = SparkSession.builder.appName("WC2026_Gold_Layer").getOrCreate()
    os.makedirs("output/gold", exist_ok=True)

    print("Loading Silver and Bronze Data...")
    enriched_tickets = spark.read.parquet("output/silver/enriched_tickets")
    fan_journeys = spark.read.parquet("output/silver/fan_journeys")
    
    bronze_venues = spark.read.parquet("output/bronze/venue_visits")
    bronze_transit = spark.read.parquet("output/bronze/transit_usage")
    bronze_spending = spark.read.parquet("output/bronze/merchant_spending")

    # Register temporary views so we can use standard SQL for aggregations
    enriched_tickets.createOrReplaceTempView("tickets")
    fan_journeys.createOrReplaceTempView("journeys")
    bronze_venues.createOrReplaceTempView("venues")
    bronze_transit.createOrReplaceTempView("transit")
    bronze_spending.createOrReplaceTempView("spending")

    print("Calculating match_revenue...")
    match_revenue = spark.sql("""
        SELECT 
            match_id,
            SUM(price) as total_revenue,
            AVG(price) as avg_ticket_price,
            COUNT(ticket_id) as tickets_sold,
            COUNT(DISTINCT fan_id) as unique_fans
        FROM tickets
        WHERE match_id IS NOT NULL
        GROUP BY match_id
    """)
    match_revenue.write.parquet("output/gold/match_revenue", mode="overwrite")

    print("Calculating fan_segments...")
    fan_segments = spark.sql("""
        SELECT 
            membership_tier,
            COUNT(DISTINCT fan_id) as fan_count,
            AVG(age) as avg_age
        FROM tickets
        GROUP BY membership_tier
    """)
    fan_segments.write.parquet("output/gold/fan_segments", mode="overwrite")

    print("Calculating channel_performance...")
    channel_performance = spark.sql("""
        SELECT 
            purchase_channel,
            COUNT(ticket_id) as ticket_count,
            SUM(price) as total_revenue,
            AVG(price) as avg_price
        FROM tickets
        GROUP BY purchase_channel
    """)
    channel_performance.write.parquet("output/gold/channel_performance", mode="overwrite")

    print("Calculating venue_performance...")
    venue_performance = spark.sql("""
        SELECT 
            venue,
            COUNT(visit_id) as total_visits,
            AVG(dwell_minutes) as avg_dwell_time
        FROM venues
        GROUP BY venue
    """)
    venue_performance.write.parquet("output/gold/venue_performance", mode="overwrite")
    
    print("Calculating daily_trends...")
    daily_trends = spark.sql("""
        SELECT 
            date,
            SUM(total_spending) as total_daily_spend,
            COUNT(DISTINCT fan_id) as total_fans_active
        FROM journeys
        GROUP BY date
    """)
    daily_trends.write.parquet("output/gold/daily_trends", mode="overwrite")

    print("Gold layer processing complete.")
    spark.stop()

if __name__ == "__main__":
    process_gold()
