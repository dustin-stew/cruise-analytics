# Databricks notebook source
# MAGIC %md
# MAGIC ### Data Exploration

# COMMAND ----------

import pyspark.sql.functions as F

# COMMAND ----------

df = spark.read.format("csv").option("header", "true").load("/Volumes/bronze/event_stream/bookings/data_engineer_viking_assessment.csv")

# COMMAND ----------

df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# ============================================
# 1. BASIC SHAPE
# ============================================

total_rows = df.count()
total_cols = len(df.columns)

print("=" * 60)
print("DATASET OVERVIEW")
print("=" * 60)
print(f"Total Rows: {total_rows:,}")
print(f"Total Columns: {total_cols}")
print(f"Columns: {df.columns}")

# ============================================
# 2. NULL ANALYSIS BY COLUMN
# ============================================

print("\n" + "=" * 60)
print("NULL ANALYSIS")
print("=" * 60)

null_counts = df.select([
    F.count(F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), c)).alias(c) 
    for c in df.columns
])

null_df = null_counts.toPandas().T
null_df.columns = ["null_count"]
null_df["null_pct"] = (null_df["null_count"] / total_rows * 100).round(2)
null_df["non_null_count"] = total_rows - null_df["null_count"]
null_df = null_df.sort_values("null_pct", ascending=False)

print("\nNull counts and percentages:")
print(null_df.to_string())

# ============================================
# 3. UNIQUENESS ANALYSIS
# ============================================

print("\n" + "=" * 60)
print("UNIQUENESS ANALYSIS")
print("=" * 60)

uniqueness = []
for col in df.columns:
    distinct_count = df.select(col).distinct().count()
    uniqueness.append({
        "column": col,
        "distinct_count": distinct_count,
        "uniqueness_pct": round(distinct_count / total_rows * 100, 2),
        "is_candidate_key": distinct_count == total_rows
    })

import pandas as pd
unique_df = pd.DataFrame(uniqueness).sort_values("uniqueness_pct", ascending=False)
print(unique_df.to_string(index=False))

# ============================================
# 4. EMAIL VALIDATION
# ============================================

print("\n" + "=" * 60)
print("EMAIL ANALYSIS")
print("=" * 60)

email_analysis = df.select(
    F.count("*").alias("total"),
    F.sum(F.when(F.col("EMAIL_ADDRESS").isNull(), 1).otherwise(0)).alias("null_emails"),
    F.sum(F.when(
        F.lower(F.col("EMAIL_ADDRESS")).rlike("^[a-z0-9._%+-]+@[a-z0-9.-]+\\.[a-z]{2,}$"), 1
    ).otherwise(0)).alias("valid_format"),
    F.sum(F.when(
        ~F.lower(F.col("EMAIL_ADDRESS")).rlike("^[a-z0-9._%+-]+@[a-z0-9.-]+\\.[a-z]{2,}$") & 
        F.col("EMAIL_ADDRESS").isNotNull(), 1
    ).otherwise(0)).alias("invalid_format"),
    F.countDistinct("EMAIL_ADDRESS").alias("unique_emails")
).collect()[0]

print(f"Total records:     {email_analysis['total']:,}")
print(f"Null emails:       {email_analysis['null_emails']:,} ({email_analysis['null_emails']/total_rows*100:.2f}%)")
print(f"Valid format:      {email_analysis['valid_format']:,} ({email_analysis['valid_format']/total_rows*100:.2f}%)")
print(f"Invalid format:    {email_analysis['invalid_format']:,} ({email_analysis['invalid_format']/total_rows*100:.2f}%)")
print(f"Unique emails:     {email_analysis['unique_emails']:,}")
print(f"Avg bookings/email: {total_rows/email_analysis['unique_emails']:.2f}")

# Show invalid emails if any
invalid_emails = df.filter(
    ~F.lower(F.col("EMAIL_ADDRESS")).rlike("^[a-z0-9._%+-]+@[a-z0-9.-]+\\.[a-z]{2,}$") & 
    F.col("EMAIL_ADDRESS").isNotNull()
).select("EMAIL_ADDRESS").distinct()

if invalid_emails.count() > 0:
    print("\nSample invalid emails:")
    invalid_emails.show(10, truncate=False)

# ============================================
# 5. PHONE NUMBER VALIDATION
# ============================================

print("\n" + "=" * 60)
print("PHONE NUMBER ANALYSIS")
print("=" * 60)

phone_analysis = df.withColumn(
    "phone_clean", F.regexp_replace(F.col("PHONE_NUM"), "[^0-9]", "")
).withColumn(
    "phone_length", F.length(F.col("phone_clean"))
)

phone_length_dist = phone_analysis.groupBy("phone_length").agg(
    F.count("*").alias("count")
).orderBy("phone_length")

print("Phone number length distribution (after removing non-numeric):")
phone_length_dist.show()

phone_validity = phone_analysis.select(
    F.count("*").alias("total"),
    F.sum(F.when(F.col("PHONE_NUM").isNull(), 1).otherwise(0)).alias("null_phones"),
    F.sum(F.when(F.col("phone_length") == 10, 1).otherwise(0)).alias("valid_10_digit"),
    F.sum(F.when(F.col("phone_length") == 11, 1).otherwise(0)).alias("valid_11_digit"),
    F.sum(F.when((F.col("phone_length") < 10) & F.col("PHONE_NUM").isNotNull(), 1).otherwise(0)).alias("too_short"),
    F.sum(F.when(F.col("phone_length") > 11, 1).otherwise(0)).alias("too_long")
).collect()[0]

print(f"\nPhone validity breakdown:")
print(f"Total records:     {phone_validity['total']:,}")
print(f"Null phones:       {phone_validity['null_phones']:,} ({phone_validity['null_phones']/total_rows*100:.2f}%)")
print(f"Valid (10 digit):  {phone_validity['valid_10_digit']:,} ({phone_validity['valid_10_digit']/total_rows*100:.2f}%)")
print(f"Valid (11 digit):  {phone_validity['valid_11_digit']:,} ({phone_validity['valid_11_digit']/total_rows*100:.2f}%)")
print(f"Too short (<10):   {phone_validity['too_short']:,} ({phone_validity['too_short']/total_rows*100:.2f}%)")
print(f"Too long (>11):    {phone_validity['too_long']:,} ({phone_validity['too_long']/total_rows*100:.2f}%)")

# ============================================
# 6. BOOKING NUMBER ANALYSIS
# ============================================

print("\n" + "=" * 60)
print("BOOKING NUMBER ANALYSIS")
print("=" * 60)

booking_analysis = df.select(
    F.count("*").alias("total"),
    F.countDistinct("BOOKING_NUMBER").alias("unique_bookings"),
    F.sum(F.when(F.col("BOOKING_NUMBER").isNull(), 1).otherwise(0)).alias("null_bookings")
).collect()[0]

print(f"Total records:       {booking_analysis['total']:,}")
print(f"Unique booking #s:   {booking_analysis['unique_bookings']:,}")
print(f"Null booking #s:     {booking_analysis['null_bookings']:,}")
print(f"Duplicate bookings:  {booking_analysis['total'] - booking_analysis['unique_bookings']:,}")

if booking_analysis['total'] != booking_analysis['unique_bookings']:
    print("\nSample duplicate booking numbers:")
    df.groupBy("BOOKING_NUMBER").agg(F.count("*").alias("cnt")) \
        .filter(F.col("cnt") > 1) \
        .orderBy(F.desc("cnt")) \
        .show(10)

# ============================================
# 7. DATE ANALYSIS
# ============================================

print("\n" + "=" * 60)
print("DATE ANALYSIS")
print("=" * 60)

date_df = df.withColumn("booking_date", F.to_date(F.col("BOOKING_DATE"))) \
            .withColumn("departure_date", F.to_date(F.col("DEPARTURE_DATE"))) \
            .withColumn("days_until_departure", F.datediff(F.col("departure_date"), F.col("booking_date")))

date_stats = date_df.select(
    F.min("booking_date").alias("earliest_booking"),
    F.max("booking_date").alias("latest_booking"),
    F.min("departure_date").alias("earliest_departure"),
    F.max("departure_date").alias("latest_departure"),
    F.avg("days_until_departure").alias("avg_days_until_departure"),
    F.min("days_until_departure").alias("min_days_until_departure"),
    F.max("days_until_departure").alias("max_days_until_departure"),
    F.expr("percentile_approx(days_until_departure, 0.5)").alias("median_days_until_departure")
).collect()[0]

print(f"Booking date range:   {date_stats['earliest_booking']} to {date_stats['latest_booking']}")
print(f"Departure date range: {date_stats['earliest_departure']} to {date_stats['latest_departure']}")
print(f"\nDays until departure (how far in advance customers book):")
print(f"  Min:    {date_stats['min_days_until_departure']}")
print(f"  Max:    {date_stats['max_days_until_departure']}")
print(f"  Avg:    {date_stats['avg_days_until_departure']:.1f}")
print(f"  Median: {date_stats['median_days_until_departure']}")

# Check for anomalies
anomaly_dates = date_df.select(
    F.sum(F.when(F.col("days_until_departure") < 0, 1).otherwise(0)).alias("departure_before_booking"),
    F.sum(F.when(F.col("days_until_departure") > 365, 1).otherwise(0)).alias("booked_over_1yr_ahead"),
    F.sum(F.when(F.col("booking_date").isNull(), 1).otherwise(0)).alias("null_booking_date"),
    F.sum(F.when(F.col("departure_date").isNull(), 1).otherwise(0)).alias("null_departure_date")
).collect()[0]

print(f"\nDate anomalies:")
print(f"  Departure before booking: {anomaly_dates['departure_before_booking']:,}")
print(f"  Booked > 1 year ahead:    {anomaly_dates['booked_over_1yr_ahead']:,}")
print(f"  Null booking dates:       {anomaly_dates['null_booking_date']:,}")
print(f"  Null departure dates:     {anomaly_dates['null_departure_date']:,}")


# ============================================
# 8. TOP VALUES PER COLUMN
# ============================================

print("\n" + "=" * 60)
print("TOP 3 VALUES PER COLUMN")
print("=" * 60)

for col in df.columns:
    print(f"\n{col}:")
    print("-" * 40)
    
    top_values = df.groupBy(col).agg(
        F.count("*").alias("count")
    ).orderBy(F.desc("count")).limit(3)
    
    top_list = top_values.collect()
    
    for row in top_list:
        value = row[col]
        count = row["count"]
        pct = count / total_rows * 100
        # Truncate long values for display
        display_val = str(value)[:50] + "..." if value and len(str(value)) > 50 else value
        print(f"  {display_val:<50} {count:>8,} ({pct:>5.2f}%)")

# COMMAND ----------


