import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ============================================
# CONFIGURATION
# ============================================

SOURCE_PATH = "/Volumes/bronze/event_stream/bookings"

# ============================================
# BRONZE LAYER
# ============================================

@dlt.table(
    name="bronze.bookings.bookings_raw",
    comment="Raw cruise booking records with ingestion metadata via Auto Loader"
)
def bookings_raw():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{SOURCE_PATH}/_schema")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{SOURCE_PATH}/")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


# ============================================
# SILVER LAYER
# ============================================

@dlt.table(
    name="silver.bookings.bookings_cleaned",
    comment="Clean, standardize, and deduplicate booking records"
)
@dlt.expect_all_or_drop({
    "valid_booking_number": "BOOKING_NUMBER IS NOT NULL",
    "has_email": "email_standardized IS NOT NULL"
})
@dlt.expect_all({
    "valid_email_format": "email_standardized RLIKE '^[a-z0-9._%+-]+@[a-z0-9.-]+\\.[a-z]{2,}$'",
    "valid_date_sequence": "departure_date >= booking_date",
    "valid_phone_format": "phone_is_valid = true"
})
def bookings_cleaned():
    df = dlt.read("bronze.bookings.bookings_raw")
    
    df_clean = df \
        .withColumn("email_standardized", F.lower(F.trim(F.col("EMAIL_ADDRESS")))) \
        .withColumn("phone_standardized", F.regexp_replace(F.col("PHONE_NUM"), "[^0-9]", "")) \
        .withColumn("phone_is_valid", 
                    (F.length(F.col("phone_standardized")) == 10) | 
                    (F.length(F.col("phone_standardized")) == 11)) \
        .withColumn("state_standardized", F.upper(F.trim(F.col("STATE")))) \
        .withColumn("guest_name_clean", F.initcap(F.trim(F.col("GUEST_NAME")))) \
        .withColumn("street_address_clean", F.initcap(F.trim(F.col("STREET_ADDRESS")))) \
        .withColumn("booking_date", F.to_date(F.col("BOOKING_DATE"))) \
        .withColumn("departure_date", F.to_date(F.col("DEPARTURE_DATE"))) \
        .withColumn("days_before_departure", F.datediff(F.col("departure_date"), F.col("booking_date"))) \
        .withColumn("customer_key", F.sha2(F.col("email_standardized"), 256))
    
    window = Window.partitionBy("BOOKING_NUMBER").orderBy(F.desc("_ingested_at"))
    
    df_deduped = df_clean \
        .withColumn("_row_num", F.row_number().over(window)) \
        .filter(F.col("_row_num") == 1) \
        .drop("_row_num")
    
    return df_deduped.select(
        F.col("BOOKING_NUMBER").alias("booking_number"),
        "customer_key",
        "guest_name_clean",
        "email_standardized",
        "phone_standardized",
        "phone_is_valid",
        "street_address_clean",
        "state_standardized",
        "booking_date",
        "departure_date",
        "days_before_departure",
        "_ingested_at",
        "_source_file"
    )



@dlt.table(
    name="silver.bookings.bookings_quarantine",
    comment="Records dropped due to missing required fields"
)
def bookings_quarantine():
    df = dlt.read("bronze.bookings.bookings_raw")
    
    df_clean = df \
        .withColumn("email_standardized", F.lower(F.trim(F.col("EMAIL_ADDRESS"))))
    
    # Capture records that would be dropped
    return df_clean.filter(
        F.col("email_standardized").isNull() | 
        (F.col("BOOKING_NUMBER").isNull())
    ).withColumn(
        "rejection_reason",
        F.when(F.col("BOOKING_NUMBER").isNull(), "missing_booking_number")
         .when(F.col("email_standardized").isNull(), "missing_email")
         .otherwise("unknown")
    ).select(
        "BOOKING_NUMBER",
        "EMAIL_ADDRESS",
        "GUEST_NAME",
        "rejection_reason",
        "_ingested_at",
        "_source_file"
    )

# ============================================
# GOLD LAYER: Customer Dimension (PII lives here)
# ============================================

@dlt.table(
    name="gold.customers.dim_customers",
    comment="Single source of truth for customer profiles. \
        PII is isolated here for governance and access control.\
        Join to fact tables via customer_key."
)
def dim_customers():

    df = dlt.read("silver.bookings.bookings_cleaned")
    
    # Dedupe to one row per customer, keeping most recent profile
    window = Window.partitionBy("customer_key").orderBy(F.desc("_ingested_at"))
    
    df_latest = df \
        .withColumn("_row_num", F.row_number().over(window)) \
        .filter(F.col("_row_num") == 1) \
        .drop("_row_num")
    
    # Aggregate booking metrics
    booking_metrics = df.groupBy("customer_key").agg(
        F.count("booking_number").alias("total_bookings"),
        F.min("booking_date").alias("first_booking_date"),
        F.max("booking_date").alias("last_booking_date"),
        F.countDistinct("departure_date").alias("unique_cruises"),
        F.avg("days_before_departure").alias("avg_days_before_departure")
    )
    
    # Join profile with metrics
    customers = df_latest.join(booking_metrics, "customer_key", "left") \
        .withColumn("days_since_last_booking", F.datediff(F.current_date(), F.col("last_booking_date"))) \
        .withColumn("loyalty_segment", F.when(F.col("total_bookings") >= 5, "loyal")
             .when(F.col("total_bookings") >= 2, "repeat")
             .otherwise("new")) \
        .withColumn("recency_segment", F.when(F.col("days_since_last_booking") <= 90, "active")
             .when(F.col("days_since_last_booking") <= 365, "lapsing")
             .otherwise("dormant")) \
        .withColumn("customer_value_score", F.round(
            F.col("total_bookings") * \
            F.when(F.col("days_since_last_booking") <= 90, 1.0)
             .when(F.col("days_since_last_booking") <= 180, 0.8)
             .when(F.col("days_since_last_booking") <= 365, 0.5)
             .otherwise(0.2),
            2
        ))
    
    return customers.select(
        "customer_key",
        "guest_name_clean",
        "email_standardized",
        "phone_standardized",
        "phone_is_valid",
        "street_address_clean",
        "state_standardized",
        "total_bookings",
        "first_booking_date",
        "last_booking_date",
        "unique_cruises",
        "avg_days_before_departure",
        "days_since_last_booking",
        "loyalty_segment",
        "recency_segment",
        "customer_value_score"
    )


# ============================================
# GOLD LAYER: Fact Bookings (joinable to customer dimension)
# ============================================

@dlt.table(
    name="gold.bookings.fct_bookings",
    comment="Booking level grain fact table with no PII, \
        joinable via customer_key to get customer attributes."
)
def fct_bookings():

    df = dlt.read("silver.bookings.bookings_cleaned")
    
    return df.select(
        "booking_number",
        "customer_key",           # Hashed email
        "state_standardized",     # Keep for filtering without join
        "booking_date",
        "departure_date",
        "days_before_departure",
        "_ingested_at",
        "_source_file"
    )


# ============================================
# GOLD LAYER: Aggregated Facts
# ============================================

@dlt.table(
    name="gold.bookings.fct_bookings_by_state",
    comment="Booking metrics by state - aggregated, no PII"
)
def fct_bookings_by_state():
    df = dlt.read("silver.bookings.bookings_cleaned")
    
    return (
        df.groupBy("state_standardized").agg(
            F.count("*").alias("total_bookings"),
            F.countDistinct("customer_key").alias("unique_customers"),
            F.avg("days_before_departure").alias("avg_days_before_departure"),
            F.min("booking_date").alias("earliest_booking"),
            F.max("booking_date").alias("latest_booking")
        )
        .withColumn(
            "bookings_per_customer",
            F.round(F.col("total_bookings") / F.col("unique_customers"), 2)
        )
        .orderBy(F.desc("total_bookings"))
    )


@dlt.table(
    name="gold.bookings.fct_bookings_monthly",
    comment="Monthly booking trends - aggregated, no PII"
)
def fct_bookings_monthly():
    df = dlt.read("silver.bookings.bookings_cleaned")
    
    return df \
        .withColumn("booking_year", F.year("booking_date")) \
        .withColumn("booking_month", F.month("booking_date")) \
        .groupBy("booking_year", "booking_month").agg(
            F.count("*").alias("total_bookings"),
            F.countDistinct("customer_key").alias("unique_bookers"),
            F.avg("days_before_departure").alias("avg_days_before_departure")
        ) \
        .withColumn("period", F.concat(F.col("booking_year"), F.lit("-"), F.lpad(F.col("booking_month"), 2, "0"))) \
        .orderBy("booking_year", "booking_month")


@dlt.table(
    name="gold.bookings.fct_departure_seasonality",
    comment="Departure seasonality - aggregated, no PII"
)
def fct_departure_seasonality():
    df = dlt.read("silver.bookings.bookings_cleaned")
    
    return df \
        .withColumn("departure_month", F.month("departure_date")) \
        .withColumn("departure_month_name", F.date_format("departure_date", "MMMM")) \
        .groupBy("departure_month", "departure_month_name").agg(
            F.count("*").alias("total_departures"),
            F.countDistinct("customer_key").alias("unique_travelers"),
            F.avg("days_before_departure").alias("avg_days_before_departure")
        ) \
        .orderBy("departure_month")


# ============================================
# GOLD LAYER: Anomalies (Hashed key can be joined to customers for investigation)
# ============================================

@dlt.table(
    name="gold.bookings.anomalies",
    comment="Anomalous bookings - join to dim_customers for investigation"
)
def anomalies():

    df = dlt.read("silver.bookings.bookings_cleaned")

    stats = df.agg(
        F.mean("days_before_departure").alias("mean_lt"),
        F.stddev("days_before_departure").alias("std_lt")
    )

    df = df.crossJoin(stats)

    df = df.withColumn(
        "z_score",
        F.round(
            F.abs(F.col("days_before_departure") - F.col("mean_lt")) / F.col("std_lt"),
            2
        )
    )

    df = df.withColumn(
        "anomaly_type",
        F.when(F.col("days_before_departure") < 0, "departure_before_booking")
        .when(F.col("z_score") > 3, "unusually_long_days_before_departure")
        .otherwise("other")
    )

    return df.filter(
        (F.col("z_score") > 3) | (F.col("days_before_departure") < 0)
    ).select(
        "booking_number",
        "customer_key",
        "state_standardized",
        "booking_date",
        "departure_date",
        "days_before_departure",
        "z_score",
        "anomaly_type",
        "_source_file"
    )
