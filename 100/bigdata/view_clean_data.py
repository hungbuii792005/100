from pyspark.sql import SparkSession

def main():
    # Khởi tạo Spark Session
    spark = SparkSession.builder \
        .appName("ViewCleanData") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    # Đường dẫn tới dữ liệu sạch (Delta Lake)
    delta_path = "/app/analysis_results/cleaned_delta"
    
    print(f"\n--- [BATCH] Đang đọc toàn bộ dữ liệu sạch từ: {delta_path} ---")
    
    try:
        # Đọc dạng Batch (không phải Stream)
        df = spark.read.format("delta").load(delta_path)
        
        count = df.count()
        print(f"📊 Tổng số bản ghi tìm thấy: {count}")
        
        if count > 0:
            print("--- 20 dòng dữ liệu mới nhất ---")
            # Sắp xếp theo thời gian giảm dần để xem cái mới nhất
            df.orderBy(df.event_time.desc()).show(20, truncate=False)
        else:
            print("⚠️ Chưa có dữ liệu nào. Hãy chạy Option 2 và thực hiện thao tác trên web.")
            
    except Exception as e:
        print(f"❌ Lỗi khi đọc dữ liệu: {e}")
        print("💡 Gợi ý: Có thể thư mục dữ liệu chưa được tạo. Hãy chạy Option 2 trước.")

if __name__ == "__main__":
    main()