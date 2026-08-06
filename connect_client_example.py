"""
Example Spark Connect client - runs on your local machine (NOT inside the
cluster), against the server deployed by scripts/setup-connect-server.sh.

Setup:
    pip install "pyspark[connect]==3.5.3"
    # (bare `pyspark` is not enough - the Connect client needs grpcio,
    # pandas and pyarrow too, pulled in by the [connect] extra)

Connect (pick one, see scripts/setup-connect-server.sh output for the exact
command):
    kubectl port-forward -n spark svc/spark-connect 15002:15002 4040:4040

Run:
    python connect_client_example.py
"""

from pyspark.sql import SparkSession

if __name__ == "__main__":
    spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()

    df = spark.createDataFrame([("hello", 1), ("world", 2)], ["word", "count"])
    df.show()

    spark.stop()
