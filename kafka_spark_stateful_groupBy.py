from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
import logging

# Set up logging to console only
logging.basicConfig(
    level=logging.INFO,  # Set log level
    format="%(asctime)s - %(levelname)s - %(message)s",  # Log format
    handlers=[
        logging.StreamHandler()  # Log to the console only
    ]
)

logger = logging.getLogger(__name__)

spark = SparkSession.builder \
    .appName("Stateful GroupBy") \
    .master("yarn") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6") \
    .getOrCreate()

# Define your schema
schema = StructType([
    StructField("user_id", StringType()),
    StructField("amount", IntegerType()),
    StructField("timestamp", TimestampType())
])


df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "pkc-619z3.us-east1.gcp.confluent.cloud:9092") \
    .option("subscribe", "trx_user_data") \
    .option("startingOffsets", "latest") \
    .option("kafka.security.protocol", "SASL_SSL") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.ssl.endpoint.identification.algorithm", "https") \
    .option(
        "kafka.sasl.jaas.config",
        'org.apache.kafka.common.security.plain.PlainLoginModule required '
        'username="MHK4SAMA3Z7NOY3C" '
        'password="cfltabOSkp7gWBZBNeALQqxmxdLBSXdUyqfzcwymugVTD19boWlAuvR8BsGzoQmg";'
    ) \
    .load()

logger.info("Read Stream Started.........")

df= df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

df= df.groupBy("user_id").agg(sum("amount").alias("total_amount"))

logger.info("Transformation DAG Created.........")

checkpoint_dir= "gs://sreaming-projects/stateful_groupby"

query= df.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("checkpointLocation", checkpoint_dir) \
    .start()
    
logger.info("Write Stream Started.........")

print("Write successful")

query.awaitTermination()