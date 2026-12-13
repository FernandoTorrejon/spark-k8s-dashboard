"""
Simple Counter Job - A minimal Spark job to verify the cluster works.

This job:
1. Creates a simple RDD with numbers 1-1000000
2. Performs parallel computation (sum, count, average)
3. Demonstrates Spark's distributed processing
"""

from pyspark.sql import SparkSession
import os
import time


def main():
    print("=" * 60)
    print("  SPARK SIMPLE COUNTER JOB")
    print("=" * 60)

    # Create Spark session
    spark = SparkSession.builder \
        .appName("SimpleCounter") \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    print(f"\n[INFO] Spark Version: {spark.version}")
    print(f"[INFO] Application ID: {sc.applicationId}")
    print(f"[INFO] Master: {sc.master}")

    # Create RDD with 1 million numbers
    start_time = time.time()
    num_elements = 1_000_000
    num_partitions = 10

    print(f"\n[STEP 1] Creating RDD with {num_elements:,} elements across {num_partitions} partitions...")
    numbers_rdd = sc.parallelize(range(1, num_elements + 1), num_partitions)

    # Perform computations
    print("[STEP 2] Computing statistics in parallel...")

    # Count
    count = numbers_rdd.count()
    print(f"  - Count: {count:,}")

    # Sum
    total_sum = numbers_rdd.sum()
    print(f"  - Sum: {total_sum:,}")

    # Average
    average = total_sum / count
    print(f"  - Average: {average:,.2f}")

    # Min/Max
    min_val = numbers_rdd.min()
    max_val = numbers_rdd.max()
    print(f"  - Min: {min_val:,}")
    print(f"  - Max: {max_val:,}")

    # More complex operation: count even/odd numbers
    print("\n[STEP 3] Counting even and odd numbers...")
    even_count = numbers_rdd.filter(lambda x: x % 2 == 0).count()
    odd_count = numbers_rdd.filter(lambda x: x % 2 != 0).count()
    print(f"  - Even numbers: {even_count:,}")
    print(f"  - Odd numbers: {odd_count:,}")

    # Reduce operation: sum of squares (demonstrates heavier computation)
    print("\n[STEP 4] Computing sum of squares (distributed reduce)...")
    sum_of_squares = numbers_rdd.map(lambda x: x * x).reduce(lambda a, b: a + b)
    print(f"  - Sum of squares: {sum_of_squares:,}")

    # DataFrame example
    print("\n[STEP 5] DataFrame operations...")
    df = spark.createDataFrame(
        [(i, i * 2, "even" if i % 2 == 0 else "odd") for i in range(1, 101)],
        ["number", "doubled", "type"]
    )

    print("  Sample data:")
    df.show(5)

    print("  Aggregation by type:")
    df.groupBy("type").agg(
        {"number": "sum", "doubled": "avg"}
    ).show()

    elapsed_time = time.time() - start_time

    print("=" * 60)
    print(f"  JOB COMPLETED SUCCESSFULLY")
    print(f"  Total time: {elapsed_time:.2f} seconds")
    print("=" * 60)

    # Keep the SparkSession (and the Spark UI on :4040) alive for debugging.
    # Set SPARK_UI_HOLD_SECONDS in the SparkApplication driver env; 0 = no pause.
    hold_seconds = int(os.environ.get("SPARK_UI_HOLD_SECONDS", "0"))
    if hold_seconds > 0:
        print(f"[DEBUG] Holding Spark UI open for {hold_seconds} seconds")
        time.sleep(hold_seconds)

    spark.stop()


if __name__ == "__main__":
    main()
