import json
import sys

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[1]")
    .appName("ehwhat-spark-test")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)
try:
    for line in sys.stdin:
        request = json.loads(line)
        try:
            frame = spark.sql(request["sql"], args=request["args"])
            reply = {"rows": [row.asDict() for row in frame.collect()]}
        except Exception as error:
            reply = {"error": str(error)}
        print(json.dumps(reply), flush=True)
finally:
    spark.stop()
