from pyspark.sql import SparkSession

def main():
    spark = SparkSession.builder \
        .appName("DeltaRealTimeReader") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    delta_path = "/app/analysis_results/cleaned_delta"
    
    print(f"--- [MONITOR] Dang doc Real-time tu Delta Table: {delta_path} ---")
    print("--- (Nhan Ctrl+C de thoat) ---")

    try:
        # Đọc dữ liệu từ Delta Lake dưới dạng Stream
        # Khi file mới được thêm vào folder Delta bởi Writer, Reader sẽ tự động nhận diện
        df = spark.readStream \
            .format("delta") \
            .load(delta_path)
        
        # In ra màn hình console
        query = df.writeStream \
            .format("console") \
            .outputMode("append") \
            .option("truncate", "false") \
            .start()
            
        query.awaitTermination()
        
    except Exception as e:
        print(f"LOI: {e}")
        print("Luu y: Ban can chay 'Phan tich voi Spark' (Option 2) truoc de tao du lieu.")

if __name__ == "__main__":
    main()