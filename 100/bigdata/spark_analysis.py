from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, from_json, window, round, count, from_utc_timestamp, max, min
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, IntegerType
import os
import json
import time
import shutil
import sys
from pymongo import MongoClient, UpdateOne

# Hàm xử lý duy nhất cho mỗi batch (Consolidated Processing)
# Giúp giảm tải cho Spark (chỉ đọc Kafka 1 lần thay vì 7 lần)
def process_batch(batch_df, batch_id):
    # Cache batch_df vì chúng ta sẽ dùng nó cho nhiều mục    đích (Stats, Heatmap, Clicks...)
    batch_df.persist()
    
    # Đếm số lượng bản ghi để debug (Thay vì return âm thầm)
    record_count = batch_df.count()
    print(f"🔍 [BATCH {batch_id}] Nhận được {record_count} bản ghi từ Kafka", flush=True)

    if record_count == 0:
        batch_df.unpersist()
        return
    
    # --- ĐO LATENCY (ĐỘ TRỄ) ---
    try:
        # Lấy timestamp lớn nhất trong batch (sự kiện mới nhất vừa nhận được)
        latest_row = batch_df.select(max("timestamp")).first()
        if latest_row and latest_row[0]:
            event_ts = latest_row[0] # Thời gian lúc user thao tác (ms)
            current_ts = int(time.time() * 1000) # Thời gian hiện tại (ms)
            latency = current_ts - event_ts
            print(f"⏱️ [LATENCY] Batch {batch_id}: Trễ {latency}ms ({latency/1000:.1f}s) từ Web -> DB", flush=True)
    except Exception as e:
        print(f"⚠️ Không đo được latency: {e}", flush=True)
        
    # Kiểm tra dữ liệu lỗi (Timestamp null do parse sai hoặc sai format)
    error_count = batch_df.filter(col("event_time").isNull()).count()
    if error_count > 0:
        print(f"⚠️ CẢNH BÁO: Có {error_count} bản ghi bị lỗi thời gian (sẽ bị bỏ qua khi tính toán)", flush=True)

    client = None
    try:
        # 1. Ghi dữ liệu sạch ra Delta Lake (Append mode)
        # Lưu ý: Hardcode đường dẫn output hoặc truyền biến global
        batch_df.write.format("delta").mode("append").option("mergeSchema", "true").save("/app/analysis_results/cleaned_delta")

        # Kết nối MongoDB (1 kết nối dùng chung cho cả batch)
        client = MongoClient("mongodb://mongo:27017/")
        db = client["user_behavior"]
        print(f"🔌 [MONGO] Đã kết nối MongoDB cho batch {batch_id}", flush=True)

        # --- 2. Stats (Window 1 min) ---
        # Tính toán trên batch hiện tại
        stats_df = batch_df.groupBy(
            window(col("event_time"), "1 minute"),
            col("event_type"),
            col("date")
        ).count()
        
        stats_data = [row.asDict() for row in stats_df.collect()]
        if stats_data:
            ops = []
            for row in stats_data:
                # row["window"] là Row(start, end)
                filter_doc = {
                    "start_time": row["window"]["start"],
                    "end_time": row["window"]["end"],
                    "event_type": row["event_type"]
                }
                # Dùng $inc để cộng dồn số lượng từ batch này vào DB
                update_doc = {
                    "$inc": {"count": row["count"]},
                    "$set": {"date": row["date"]}
                }
                ops.append(UpdateOne(filter_doc, update_doc, upsert=True))
            if ops: 
                db["stats"].bulk_write(ops)
                print(f"✅ [MONGO] Đã ghi {len(ops)} bản ghi vào 'stats'", flush=True)

        # --- 3. Heatmap ---
        heatmap_df = batch_df \
            .filter(col("event_type") == "mousemove") \
            .filter((col("x") > 0) & (col("y") > 0)) \
            .groupBy(
                col("date"),
                (round(col("x") / 20) * 20).cast("int").alias("x"),
                (round(col("y") / 20) * 20).cast("int").alias("y")
            ).count().withColumnRenamed("count", "value")
            
        heatmap_data = [row.asDict() for row in heatmap_df.collect()]
        if heatmap_data:
            ops = []
            for row in heatmap_data:
                filter_doc = {"x": row["x"], "y": row["y"], "date": row["date"]}
                ops.append(UpdateOne(filter_doc, {"$inc": {"value": row["value"]}}, upsert=True))
            if ops: 
                db["heatmap"].bulk_write(ops)
                print(f"✅ [MONGO] Đã ghi {len(ops)} bản ghi vào 'heatmap'", flush=True)

        # --- 4. Clicks ---
        clicks_df = batch_df \
            .filter(col("event_type") == "click") \
            .groupBy("date", "target_element") \
            .count().withColumnRenamed("count", "click_count")
            
        clicks_data = [row.asDict() for row in clicks_df.collect()]
        if clicks_data:
            ops = []
            for row in clicks_data:
                filter_doc = {"target_element": row["target_element"], "date": row["date"]}
                ops.append(UpdateOne(filter_doc, {"$inc": {"click_count": row["click_count"]}}, upsert=True))
            if ops: db["clicks"].bulk_write(ops)

        # --- 5. Click Coords ---
        coords_df = batch_df \
            .filter(col("event_type") == "click") \
            .groupBy("date", "x", "y") \
            .count().withColumnRenamed("count", "click_count")
            
        coords_data = [row.asDict() for row in coords_df.collect()]
        if coords_data:
            ops = []
            for row in coords_data:
                filter_doc = {"x": row["x"], "y": row["y"], "date": row["date"]}
                ops.append(UpdateOne(filter_doc, {"$inc": {"click_count": row["click_count"]}}, upsert=True))
            if ops: db["click_coords"].bulk_write(ops)

        # --- 6. Daily ---
        daily_df = batch_df.groupBy("date").count()
        daily_data = [row.asDict() for row in daily_df.collect()]
        if daily_data:
            ops = []
            for row in daily_data:
                filter_doc = {"date": row["date"]}
                ops.append(UpdateOne(filter_doc, {"$inc": {"event_count": row["count"]}}, upsert=True))
            if ops: db["daily_stats"].bulk_write(ops)

        # --- 7. Browser ---
        browser_df = batch_df.groupBy("date", "browser").count().withColumnRenamed("count", "user_count")
        browser_data = [row.asDict() for row in browser_df.collect()]
        if browser_data:
            ops = []
            for row in browser_data:
                filter_doc = {"browser": row["browser"], "date": row["date"]}
                ops.append(UpdateOne(filter_doc, {"$inc": {"user_count": row["user_count"]}}, upsert=True))
            if ops: db["browser_stats"].bulk_write(ops)

        # --- 8. Session Duration (Metadata) ---
        # Theo dõi thời gian bắt đầu và kết thúc của từng session
        session_df = batch_df.groupBy("session_id").agg(
            min("timestamp").alias("min_ts"),
            max("timestamp").alias("max_ts")
        )
        session_data = [row.asDict() for row in session_df.collect()]
        if session_data:
            ops = []
            for row in session_data:
                filter_doc = {"session_id": row["session_id"]}
                # Cập nhật: Giữ thời gian nhỏ nhất làm start, lớn nhất làm end
                update_doc = {
                    "$min": {"start_time": row["min_ts"]},
                    "$max": {"end_time": row["max_ts"]}
                }
                ops.append(UpdateOne(filter_doc, update_doc, upsert=True))
            if ops: db["session_metadata"].bulk_write(ops)

        print(f"Batch {batch_id} processed successfully.")

    except Exception as e:
        print(f"Batch {batch_id} ERROR: {e}")
        print(f"❌ Batch {batch_id} ERROR: {e}", flush=True)
    finally:
        if client: client.close()
        batch_df.unpersist()

def main():
    # 1. Khởi tạo SparkSession
    spark = SparkSession.builder \
        .appName("CleanAndAnalyzeStreaming") \
        .getOrCreate()
    
    # Giảm bớt log để dễ nhìn
    spark.sparkContext.setLogLevel("WARN")
    
    # Đường dẫn HDFS thật (thay vi folder ao /app/hdfs)
    # 'namenode' la ten container Hadoop trong Docker network (cong mac dinh 9000)
    # Duong dan phai khop voi duong dan ma receive.py da gui len (/user/data/...)
    # input_path = "hdfs://namenode:9000/user/data/user_behavior" # Khong dung file nua
    # Sử dụng đường dẫn local trong container (đã mount ra ngoài Windows) để dễ xem file JSON
    output_path_clean = "/app/analysis_results/cleaned_delta"
    checkpoint_path = "/app/checkpoints"

    # --- FIX: Xóa checkpoint cũ để tránh lỗi ConcurrentModification/FileAlreadyExists trên Docker/Windows ---
    # Xoa ca checkpoint va output delta de dam bao chay lai tu dau sach se
    for path in [checkpoint_path, output_path_clean]:
        if os.path.exists(path):
            print(f"--- [INFO] Dang xoa du lieu cu: {path} ---")
            try:
                shutil.rmtree(path, ignore_errors=True)
                if os.path.exists(path): # Fallback neu shutil khong xoa duoc (dac biet tren Docker)
                    os.system(f"rm -rf {path}")
            except Exception as e:
                print(f"⚠️ Khong the xoa {path}: {e}")

    # Dinh nghia Schema (Bat buoc doi voi Streaming JSON)
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("page_url", StringType(), True),
        StructField("timestamp", LongType(), True),
        StructField("x", IntegerType(), True),
        StructField("y", IntegerType(), True),
        StructField("target_element", StringType(), True),
        StructField("extra", StructType([
            StructField("speed", DoubleType(), True),
            StructField("pause_duration", LongType(), True)
        ]), True),
        StructField("viewport", StructType([
            StructField("width", IntegerType(), True),
            StructField("height", IntegerType(), True)
        ]), True),
        StructField("browser", StringType(), True),
        StructField("device_type", StringType(), True)
    ])

    print(f"--- [Streaming] Dang doc truc tiep tu Kafka (Topic: mouse) ---")
    
    try:
        # 2. Đọc dữ liệu dạng Stream tu Kafka
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:29092") \
            .option("subscribe", "mouse") \
            .option("startingOffsets", "earliest") \
            .load() \
            .select(from_json(col("value").cast("string"), schema).alias("data")) \
            .select("data.*")
        
        # 3. Làm sạch & Biến đổi
        df_clean = df.select(
            col("event_id"),
            col("user_id"),
            col("session_id"),
            col("event_type"),
            col("page_url"),
            col("timestamp"), # Giữ lại cột timestamp gốc (ms) để đo latency
            (col("timestamp") / 1000).cast("timestamp").alias("event_time"),
            # FIX: Chuyen doi mui gio sang GMT+7 (Vietnam) truoc khi lay ngay de khong bi lech sang hom truoc
            date_format(from_utc_timestamp((col("timestamp") / 1000).cast("timestamp"), "Asia/Ho_Chi_Minh"), "yyyy-MM-dd").alias("date"),
            col("x"),
            col("y"),
            col("target_element"),
            col("extra.speed").alias("speed"),
            col("extra.pause_duration").alias("pause_duration"),
            col("viewport.width").alias("viewport_width"),
            col("viewport.height").alias("viewport_height"),
            col("browser"),
            col("device_type")
        )
        
        # --- TỐI ƯU HÓA: GỘP TẤT CẢ VÀO 1 QUERY DUY NHẤT ---
        # Thay vì chạy 7 query riêng lẻ (gây quá tải đọc Kafka), ta dùng foreachBatch
        # để xử lý tất cả logic tính toán và ghi DB trong 1 lần đọc.
        
        query = df_clean.writeStream \
            .outputMode("append") \
            .trigger(processingTime='0 seconds') \
            .foreachBatch(process_batch) \
            .option("checkpointLocation", checkpoint_path + "/main_stream") \
            .start()
        
        # Chờ tất cả query cùng chạy
        spark.streams.awaitAnyTermination()

    except Exception as e:
        print(f"LOI: {e}")
        sys.exit(1)
    
    spark.stop()

if __name__ == "__main__":
    main()