import subprocess
import sys
import os
import shutil

def run_spark_analysis_docker(script_name="spark_analysis.py"):
    """Chạy script phân tích bằng PySpark bên trong Docker"""
    print(f"\n🚀 Bắt đầu chạy {script_name} bằng PySpark (trong Docker)...")
    print("   (Đảm bảo Docker và các container đang chạy: docker-compose up -d)")

    # Đảm bảo lệnh chạy trong thư mục chứa file docker-compose.yml (cùng thư mục với script này)
    base_dir = os.path.dirname(os.path.abspath(__file__))
    
    # Tìm kiếm file compose trong thư mục hiện tại và các thư mục lân cận (như kafka_pyspark)
    search_dirs = [
        base_dir,
        os.path.join(os.path.dirname(base_dir), "kafka_pyspark"),
        os.path.join(os.path.dirname(base_dir), "kafka")
    ]
    
    # Tìm file compose hợp lệ (hỗ trợ nhiều tên khác nhau như .yml, .yaml)
    possible_files = ["docker-compose.yml", "docker-compose.yaml", "compose.yml", "compose.yaml"]
    compose_file = None
    script_dir = base_dir

    for d in search_dirs:
        if os.path.exists(d):
            for f in possible_files:
                f_path = os.path.join(d, f)
                if os.path.exists(f_path):
                    compose_file = f_path
                    script_dir = d
                    print(f"   ✅ Tìm thấy file cấu hình tại: {compose_file}")
                    break
        if compose_file:
            break
            
    if not compose_file:
        print(f"⚠️ Không tìm thấy file docker-compose.yml tại {base_dir} hoặc ../kafka_pyspark")
        print("   (Nếu thư mục Kafka/Docker nằm ở ngoài, hãy nhập đường dẫn bên dưới)")
        user_path = input("👉 Nhập đường dẫn thư mục chứa docker-compose.yml: ").strip()
        user_path = user_path.strip('"').strip("'") # Xử lý dấu ngoặc kép nếu copy path

        if os.path.isdir(user_path):
            for f in possible_files:
                f_path = os.path.join(user_path, f)
                if os.path.exists(f_path):
                    compose_file = f_path
                    script_dir = os.path.abspath(user_path)
                    break
        elif os.path.isfile(user_path) and os.path.basename(user_path) in possible_files:
            compose_file = user_path
            script_dir = os.path.dirname(os.path.abspath(user_path))

        if not compose_file:
            print("❌ Lỗi: Vẫn không tìm thấy file docker-compose.yml hợp lệ.")
            return False

    # Tự động start container để tránh lỗi "service is not running"
    print("   🔄 Đang kiểm tra và khởi động các services (nếu cần)...")
    subprocess.run(["docker", "compose", "-f", compose_file, "up", "-d"])

    # Tự động cài đặt pymongo nếu chạy script spark_analysis.py
    if script_name == "spark_analysis.py":
        print("   📦 Đang kiểm tra và cài đặt thư viện `pymongo` trong container...")
        subprocess.run(["docker", "compose", "-f", compose_file, "exec", "--user", "root", "spark", "pip", "install", "pymongo"])

    # Xác định các packages cần thiết dựa trên tên script
    packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        "io.delta:delta-spark_2.12:3.0.0"
    ]
    
    if "mongo" in script_name:
        packages.append("org.mongodb.spark:mongo-spark-connector_2.12:10.3.0")
    else:
        packages.append("com.mysql:mysql-connector-j:8.0.33")

    packages_str = ",".join(packages)

    # Sử dụng "docker compose" (V2) thay vì "docker-compose" để ổn định hơn trên Windows
    command = [
        "docker", "compose", "-f", compose_file, "exec", "--user", "root", "spark",
        "/opt/spark/bin/spark-submit", 
        "--conf", "spark.jars.ivy=/tmp/.ivy",
        "--packages", packages_str,
        "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
        "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
        f"/app/{script_name}"
    ]
    
    try:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, 
                                   text=True, encoding='utf-8', errors='ignore', cwd=script_dir)
        
        print("\n--- KẾT QUẢ PHÂN TÍCH (SPARK) ---")
        while True:
            output = process.stdout.readline()
            if output == '' and process.poll() is not None:
                break
            if output:
                print(output.strip())
        
        rc = process.poll()
        if rc == 0:
            print("\n✅ Phân tích (Spark) hoàn thành!")
            return True
        else:
            print(f"\n❌ Phân tích (Spark) thất bại với mã lỗi: {rc}")
            print("💡 Gợi ý: Kiểm tra log Docker, đảm bảo file `spark_analysis.py` tồn tại và không có lỗi cú pháp.")
            return False

    except FileNotFoundError:
        print("❌ Lỗi: Lệnh `docker-compose` không được tìm thấy.")
        print("   Vui lòng cài đặt Docker và Docker Compose và đảm bảo chúng có trong PATH.")
        return False
    except Exception as e:
        print(f"❌ Lỗi khi chạy Spark trong Docker: {e}")
        return False

def run_web_server():
    """Chạy Web Server (FastAPI) để xem Dashboard"""
    print("\n🚀 Đang khởi động Web Server...")
    print("   👉 Dashboard: http://127.0.0.1:8000/analytics")
    print("   (Nhấn Ctrl+C để dừng server)")

    if not os.path.exists('run_server.py'):
        print("❌ Lỗi: Không tìm thấy file run_server.py")
        return False

    try:
        # Chạy script run_server.py
        subprocess.run([sys.executable, "run_server.py"])
        return True
    except KeyboardInterrupt:
        print("\n🛑 Server đã dừng.")
        return True
    except Exception as e:
        print(f"❌ Lỗi khi chạy server: {e}")
        return False

def clear_mongo_data():
    """Xóa toàn bộ dữ liệu cũ trong MongoDB để tránh trùng lặp"""
    confirm = input("⚠️  CẢNH BÁO: Bạn sắp xóa toàn bộ dữ liệu phân tích cũ trong MongoDB. Dữ liệu sẽ được tính toán lại từ Kafka khi chạy Spark. Tiếp tục? (y/n): ")
    if confirm.lower() != 'y':
        print("❌ Đã hủy thao tác.")
        return False

    print("\n🧹 Đang dọn dẹp dữ liệu cũ trong MongoDB...")
    try:
        from pymongo import MongoClient
        # Kết nối localhost vì chạy từ máy host
        client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=3000)
        db = client["user_behavior"]
        
        collections = [
            "stats", "heatmap", "clicks", "daily_stats", "browser_stats", 
            "click_coords", "session_metadata"
        ]
        
        for col in collections:
            db[col].delete_many({})
            print(f"   - Đã xóa sạch collection: {col}")

        # Xóa checkpoint của Spark để đảm bảo nó đọc lại từ đầu (earliest)
        base_dir = os.path.dirname(os.path.abspath(__file__))
        checkpoint_dir = os.path.join(base_dir, "checkpoints_v2")
        if os.path.exists(checkpoint_dir):
            print(f"   🧹 Đang xóa checkpoint Spark: {checkpoint_dir}...")
            shutil.rmtree(checkpoint_dir)
            print("   ✅ Đã xóa checkpoint thành công.")
            
        print("✅ Dọn dẹp hoàn tất! Bạn có thể chạy lại Spark Analysis.")
        return True
    except ImportError:
        print("⚠️ Chưa cài thư viện `pymongo`. Đang cài đặt...")
        subprocess.run([sys.executable, "-m", "pip", "install", "pymongo"])
        return clear_mongo_data() # Thử lại sau khi cài
    except Exception as e:
        print(f"❌ Lỗi khi xóa dữ liệu: {e}")
        print("   (Hãy đảm bảo Docker container MongoDB đang chạy)")
        return False

if __name__ == "__main__":
    print("--- MENU QUẢN LÝ HỆ THỐNG ---")
    print("1. 🚀 Chạy xử lý dữ liệu (Spark Streaming -> MongoDB)")
    print("2. 🌐 Khởi động Web Server (Dashboard)")
    print("3. 🛠️ Kiểm tra dữ liệu MongoDB (Local)")
    print("4. 🧹 Xóa toàn bộ dữ liệu cũ (Reset Database)")
    
    choice = input("👉 Nhập lựa chọn (1-4): ")

    success = False
    if choice == '1':
        # Chạy Spark Analysis (tương ứng Option 2 cũ)
        script_to_run = "spark_analysis.py"
        
        try:
            import pyspark
        except ImportError:
            print("\n⚠️ Thư viện `pyspark` chưa được cài đặt trên máy local.")
            print("   Mặc dù script chạy trong Docker, cài đặt nó sẽ giúp IDE không báo lỗi.")
            install = input("   Bạn có muốn cài đặt `pyspark` ngay bây giờ? (y/n): ")
            if install.lower() == 'y':
                subprocess.run([sys.executable, "-m", "pip", "install", "pyspark"])
        except Exception as e:
            print(f"\n⚠️ Cảnh báo: Không thể import `pyspark` trên máy local ({e}).")
            print("   Đừng lo, script vẫn sẽ chạy phân tích bên trong Docker.")

        success = run_spark_analysis_docker(script_to_run)

    elif choice == '2':
        success = run_web_server()

    elif choice == '3':
        if os.path.exists("check_mongo.py"):
            subprocess.run([sys.executable, "check_mongo.py"])
            success = True
        else:
            print("❌ Không tìm thấy file check_mongo.py")
            
    elif choice == '4':
        success = clear_mongo_data()
    else:
        print("Lựa chọn không hợp lệ.")

    if success:
        print("\n🎉 Tất cả hoàn thành! Truy cập http://127.0.0.1:8000/analytics để xem dashboard.")
    else:
        print("\n💥 Có lỗi xảy ra. Vui lòng kiểm tra lại.")