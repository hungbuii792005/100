import logging
import os
import shutil
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, window, desc, from_unixtime
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, MapType, LongType

# Cấu hình Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def main():
    # Khởi tạo Spark Session với cấu hình MongoDB
    spark = SparkSession.builder \
        .appName("KafkaToMongoAnalytics") \
        .config("spark.mongodb.write.connection.uri", "mongodb://mongo:27017/user_behavior") \
        .config("spark.mongodb.read.connection.uri", "mongodb://mongo:27017/user_behavior") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Xóa checkpoint cũ để tránh lỗi ConcurrentModificationException khi restart
    checkpoint_base = "/tmp/checkpoints"
    if os.path.exists(checkpoint_base):
        try:
            shutil.rmtree(checkpoint_base)
            logger.info(f"Da xoa checkpoint cu: {checkpoint_base}")
        except Exception as e:
            logger.warning(f"Khong the xoa checkpoint: {e}")

    # Schema dữ liệu JSON từ Kafka (khớp với MouseEvent trong FastAPI)
    schema = StructType([
        StructField("event_id", StringType()),
        StructField("session_id", StringType()),
        StructField("timestamp", LongType()),
        StructField("event_type", StringType()),
        StructField("page_url", StringType()),
        StructField("x", IntegerType()),
        StructField("y", IntegerType()),
        StructField("target_element", StringType()),
        StructField("browser", StringType())
    ])

    # 1. Đọc từ Kafka
    df_kafka = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "mouse") \
        .option("startingOffsets", "latest") \
        .load()

    # Parse JSON
    df_parsed = df_kafka.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    # --- XỬ LÝ ANALYTICS ---

    # A. Heatmap: Gom nhóm theo toạ độ (x, y)
    # Làm tròn toạ độ để gom nhóm tốt hơn (ví dụ: chia cho 10 rồi nhân 10)
    heatmap_df = df_parsed \
        .filter(col("event_type") == "mousemove") \
        .withColumn("x", (col("x") / 10).cast("int") * 10) \
        .withColumn("y", (col("y") / 10).cast("int") * 10) \
        .groupBy("x", "y") \
        .count() \
        .withColumnRenamed("count", "value")

    # B. Clicks: Đếm số click vào các phần tử
    clicks_df = df_parsed \
        .filter(col("event_type") == "click") \
        .groupBy("target_element") \
        .count() \
        .withColumnRenamed("count", "click_count")

    # C. Stats: Thống kê loại sự kiện (để vẽ biểu đồ tròn Event)
    stats_df = df_parsed \
        .groupBy("event_type") \
        .count()

    # D. Browser: Thống kê trình duyệt (để vẽ biểu đồ Browser)
    browser_df = df_parsed \
        .groupBy("browser") \
        .count() \
        .withColumnRenamed("count", "user_count")

    # E. Daily: Thống kê theo ngày
    daily_df = df_parsed \
        .withColumn("date", from_unixtime(col("timestamp") / 1000, "yyyy-MM-dd")) \
        .groupBy("date") \
        .count() \
        .withColumnRenamed("count", "event_count")

    # --- GHI XUỐNG MONGODB ---

    # Hàm ghi batch cho Heatmap (Upsert)
    def write_heatmap_mongo(batch_df, batch_id):
        batch_df.write \
            .format("mongodb") \
            .mode("overwrite") \
            .option("database", "user_behavior") \
            .option("collection", "heatmap") \
            .option("replaceDocument", "false") \
            .save()

    # Hàm ghi batch cho Clicks
    def write_clicks_mongo(batch_df, batch_id):
        batch_df.write \
            .format("mongodb") \
            .mode("overwrite") \
            .option("database", "user_behavior") \
            .option("collection", "clicks") \
            .save()

    # Hàm ghi batch cho Stats
    def write_stats_mongo(batch_df, batch_id):
        batch_df.write \
            .format("mongodb") \
            .mode("overwrite") \
            .option("database", "user_behavior") \
            .option("collection", "stats") \
            .save()

    # Hàm ghi batch cho Browser
    def write_browser_mongo(batch_df, batch_id):
        batch_df.write \
            .format("mongodb") \
            .mode("overwrite") \
            .option("database", "user_behavior") \
            .option("collection", "browser_stats") \
            .save()

    # Hàm ghi batch cho Daily
    def write_daily_mongo(batch_df, batch_id):
        batch_df.write \
            .format("mongodb") \
            .mode("overwrite") \
            .option("database", "user_behavior") \
            .option("collection", "daily_stats") \
            .save()

    # Khởi chạy các Stream (Output Mode: Update/Complete để lấy kết quả tổng hợp)
    query_heatmap = heatmap_df.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_heatmap_mongo) \
        .option("checkpointLocation", "/tmp/checkpoints/heatmap") \
        .start()

    query_clicks = clicks_df.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_clicks_mongo) \
        .option("checkpointLocation", "/tmp/checkpoints/clicks") \
        .start()

    query_stats = stats_df.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_stats_mongo) \
        .option("checkpointLocation", "/tmp/checkpoints/stats") \
        .start()

    query_browser = browser_df.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_browser_mongo) \
        .option("checkpointLocation", "/tmp/checkpoints/browser") \
        .start()

    query_daily = daily_df.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_daily_mongo) \
        .option("checkpointLocation", "/tmp/checkpoints/daily") \
        .start()

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()