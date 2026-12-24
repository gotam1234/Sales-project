from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_date, to_timestamp

URL = "jdbc:postgresql://postgres:5432/salesdb"
PROPS = {"user": "sales", "password": "sales", "driver": "org.postgresql.Driver"}

spark = SparkSession.builder.appName("SalesStream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

products = spark.read.jdbc(URL, "dim_product", properties=PROPS).select("product_id", "price")

schema = "sale_id STRING, sold_at STRING, customer_id INT, product_id INT, quantity INT"
sales = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "sales")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
    .select(from_json(col("value").cast("string"), schema).alias("s"))
    .select("s.*"))

enriched = (sales
    .withColumn("sold_at", to_timestamp("sold_at"))
    .withColumn("date_id", to_date("sold_at"))
    .join(products, "product_id")
    .withColumn("amount", col("quantity") * col("price"))
    .drop("price"))

def save(batch, batch_id):
    batch.write.jdbc(URL, "fact_sales", mode="append", properties=PROPS)
    print(f"saved batch {batch_id}", flush=True)

(enriched.writeStream
    .foreachBatch(save)
    .option("checkpointLocation", "/data/checkpoint_kafka")
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination())
