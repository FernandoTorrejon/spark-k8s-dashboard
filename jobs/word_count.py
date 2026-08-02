"""
Word Count Job - Classic MapReduce example on Spark.

This job:
1. Creates sample text data
2. Performs word count using MapReduce pattern
3. Shows top words by frequency
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, lower, regexp_replace, desc
import time


SAMPLE_TEXT = """
Apache Spark is a unified analytics engine for large-scale data processing.
Spark provides high-level APIs in Java Scala Python and R and an optimized engine.
Spark runs on Hadoop YARN Kubernetes and standalone clusters.
Spark can access diverse data sources including HDFS Cassandra HBase and S3.
Spark SQL lets you query structured data inside Spark programs.
Spark Streaming enables scalable fault-tolerant stream processing.
MLlib is Spark library for machine learning at scale.
GraphX is Spark API for graphs and graph-parallel computation.
Spark is fast because it uses in-memory computing and optimized query execution.
Spark is easy to use with simple APIs for complex analytics.
Kubernetes is an open-source container orchestration platform.
Kubernetes automates deployment scaling and management of containerized applications.
Spark on Kubernetes enables running Spark natively on Kubernetes clusters.
The Spark Operator manages Spark applications on Kubernetes.
"""


def main():
    print("=" * 60)
    print("  SPARK WORD COUNT JOB")
    print("=" * 60)

    spark = SparkSession.builder \
        .appName("WordCount") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    print(f"\n[INFO] Spark Version: {spark.version}")
    print(f"[INFO] Application ID: {spark.sparkContext.applicationId}")

    start_time = time.time()

    # Create DataFrame from text
    print("\n[STEP 1] Loading text data...")
    lines = SAMPLE_TEXT.strip().split('\n')
    df = spark.createDataFrame([(line,) for line in lines], ["line"])
    print(f"  - Loaded {df.count()} lines")

    # Word count using DataFrame API
    print("\n[STEP 2] Performing word count...")
    words_df = df.select(
        explode(
            split(
                lower(regexp_replace(col("line"), "[^a-zA-Z\\s]", "")),
                "\\s+"
            )
        ).alias("word")
    ).filter(col("word") != "")

    word_counts = words_df.groupBy("word").count().orderBy(desc("count"))

    total_words = words_df.count()
    unique_words = word_counts.count()

    print(f"  - Total words: {total_words}")
    print(f"  - Unique words: {unique_words}")

    # Show top 20 words
    print("\n[STEP 3] Top 20 most frequent words:")
    print("-" * 30)
    word_counts.show(20, truncate=False)

    # Find Spark-related words
    print("\n[STEP 4] Spark-related word frequencies:")
    spark_words = word_counts.filter(col("word").contains("spark"))
    spark_words.show(truncate=False)

    # Statistics
    print("\n[STEP 5] Word frequency statistics:")
    word_counts.describe("count").show()

    elapsed_time = time.time() - start_time

    print("=" * 60)
    print(f"  JOB COMPLETED SUCCESSFULLY")
    print(f"  Total time: {elapsed_time:.2f} seconds")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
