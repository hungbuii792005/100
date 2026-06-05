# Hệ Thống Phân Tích Hành Vi Chuột

Hệ thống thu thập và phân tích hành vi người dùng trên website sử dụng FastAPI và Apache Spark.
 # hadoop
localhost:9870
## Cách chạy WEB
Đầu tiên là cách chạy sever web localhost:9870(Chính bảo :_:)
E:/100/bigdata/venv/Scripts/Activate.ps1
>> 
cd E:\100\bigdata
python .\run_analysis.py
Chọn 1,2 trên hai cái terminal khác nhau để chạy kafka với spark nha.


1. Mở PowerShell tại thư mục `bigdata`.
2. Kích hoạt môi trường ảo:
   `.\venv\Scripts\Activate.ps1`
   *(Nếu gặp lỗi chữ đỏ, chạy lệnh này để cấp quyền: `Set-ExecutionPolicy RemoteSigned -Scope CurrentUser`)*
3. Chạy server:
   `python run_server.py`

## Cách chạy phần thế của spark nếu chưa làm được (để chống cháy)
Tiếp theo là cách chạy file run_analysis (đây là file Chính làm để thay thế cho spark vì trên win khó làm spark lắm)
python .\run_analysis.py

## Cấu Trúc Dự Án

```
bigdata/
├── dashboard.html              # Trang web demo (được theo dõi)
├── analytics_dashboard.html    # Dashboard hiển thị kết quả phân tích
├── dashboard.css               # CSS cho dashboard
├── event.js                    # JavaScript thu thập dữ liệu chuột
├── receive.py                  # Server FastAPI nhận dữ liệu
├── spark_analysis.py           # Script phân tích dữ liệu với Spark
├── run_server.py              # Script chạy server
├── run_analysis.py             # Script chạy phân tích
├── requirements.txt            # Dependencies Python
├── result.json                 # Dữ liệu thô (backup)
├── analysis_results/           # Kết quả phân tích (JSON)
│   ├── summary_stats.json
│   ├── event_counts.json
│   ├── daily_counts.json
│   ├── device_counts.json
│   ├── browser_counts.json
│   ├── mouse_stats.json
│   └── target_counts.json
└── hdfs/                      # Dữ liệu theo ngày (mô phỏng HDFS)
    └── user_behavior/
        └── date=YYYY-MM-DD/
            └── data.json
```

## Cài Đặt

1. **Cài đặt dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Cài đặt Apache Spark:**
   - Tải Spark từ https://spark.apache.org/downloads.html
   - Đặt biến môi trường SPARK_HOME
   - Thêm spark/bin vào PATH

## Chạy Hệ Thống

### 1. Khởi động Server
```bash
python run_server.py
```
Server sẽ chạy trên http://127.0.0.1:8000

### 2. Truy cập Website
- Mở http://127.0.0.1:8000 để xem trang web demo
- Di chuyển chuột và click để tạo dữ liệu

### 3. Chạy Phân Tích
```bash
python run_analysis.py
```
Script sẽ:
- Đọc dữ liệu từ thư mục hdfs/
- Phân tích với Spark
- Lưu kết quả vào analysis_results/

### 4. Xem Kết Quả
- Truy cập http://127.0.0.1:8000/analytics để xem dashboard phân tích
- Hoặc xem trực tiếp file JSON trong analysis_results/

## API Endpoints

- `GET /` - Trang web demo
- `GET /analytics` - Dashboard phân tích
- `POST /api/connect` - Nhận dữ liệu từ client

## Dữ Liệu Thu Thập

Mỗi sự kiện chuột bao gồm:
- `event_id`: ID duy nhất của sự kiện
- `session_id`: ID phiên làm việc
- `user_id`: ID người dùng
- `timestamp`: Thời gian (milliseconds)
- `event_type`: Loại sự kiện (mousemove, click)
- `page_url`: URL của trang
- `x, y`: Tọa độ chuột
- `target_element`: Phần tử HTML mục tiêu
- `device_type`: Loại thiết bị (desktop/mobile)
- `browser`: Trình duyệt
- `extra.speed`: Tốc độ di chuyển (px/ms)
- `extra.pause_duration`: Thời gian dừng (ms)

## Kết Quả Phân Tích

Hệ thống tạo ra các báo cáo:
- **summary_stats.json**: Thống kê tổng quan
- **event_counts.json**: Số lượng theo loại sự kiện
- **daily_counts.json**: Sự kiện theo ngày
- **device_counts.json**: Phân bổ thiết bị
- **browser_counts.json**: Phân bổ trình duyệt
- **mouse_stats.json**: Thống kê di chuyển chuột
- **target_counts.json**: Top phần tử được tương tác

## Lưu Ý

- Dữ liệu được lưu theo ngày trong thư mục hdfs/
- Spark đọc dữ liệu từ tất cả các file date=*/data.json
- Dashboard phân tích tự động tải dữ liệu từ analysis_results/
- Có thể chạy phân tích nhiều lần để cập nhật kết quả