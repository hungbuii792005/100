# receive.py (FastAPI + Kafka Producer)
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles
from typing import List, Dict
from pydantic import BaseModel
import json, os, logging
from kafka import KafkaProducer
from pymongo import MongoClient

# BASE_DIR: thư mục chứa file này
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount folder static
# Mount thu muc hien tai (BASE_DIR) de tim thay images, css, js ngay tai thu muc goc
app.mount("/static", StaticFiles(directory=BASE_DIR), name="static")

# Tạo folder lưu kết quả
os.makedirs(os.path.join(BASE_DIR, "analysis_results"), exist_ok=True)

# Kafka producer
try:
    producer = KafkaProducer(
        bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        linger_ms=0,  # Gửi ngay lập tức khi có tin nhắn, không chờ gom batch
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    logger.info("✅ Đã kết nối thành công đến Kafka!")
except Exception as e:
    logger.warning(f"⚠️ Không thể kết nối đến Kafka: {e}")
    logger.warning("   Server sẽ chạy ở chế độ 'chỉ lưu file' (không gửi Kafka).")
    producer = None

# MongoDB Connection
try:
    # Kết nối đến MongoDB (localhost vì chạy từ máy host, port 27017 đã map trong docker-compose)
    mongo_client = MongoClient("mongodb://127.0.0.1:27018/")
    db = mongo_client["user_behavior"]
    logger.info("✅ Đã kết nối thành công đến MongoDB!")
except Exception as e:
    logger.error(f"⚠️ Không thể kết nối MongoDB: {e}")
    db = None

# Data model
class ExtraData(BaseModel):
    speed: float
    pause_duration: int

class MouseEvent(BaseModel):
    event_id: str
    session_id: str
    user_id: str
    timestamp: int
    event_type: str
    page_url: str
    x: int
    y: int
    target_element: str
    viewport: Dict[str, int]
    screen_width: int
    screen_height: int
    device_type: str
    browser: str
    extra: ExtraData
    meta: Dict[str, str]

@app.get("/")
async def read_root():
    return FileResponse(os.path.join(BASE_DIR, "dashboard.html"))

@app.get('/favicon.ico', include_in_schema=False)
async def favicon():
    # Return 204 No Content to avoid 404 errors in logs for favicon
    return Response(status_code=204)

@app.get("/analytics")
async def analytics_dashboard():
    return FileResponse(os.path.join(BASE_DIR, "analytics_dashboard.html"))

@app.get("/test")
async def test_endpoint():
    return {
        "message": "Server is working",
        "analysis_files": os.listdir(os.path.join(BASE_DIR, "analysis_results"))
        if os.path.exists(os.path.join(BASE_DIR, "analysis_results")) else []
    }

@app.get("/api/stats")
async def get_stats():
    """API đọc dữ liệu thống kê từ MongoDB"""
    if db is None: return []
    # Lấy dữ liệu mới nhất từ collection stats
    # Lưu ý: Spark Streaming ghi đè hoặc append, ở đây ta lấy tất cả và aggregate lại nếu cần
    # FIX: Sort theo ngày và thời gian bắt đầu để biểu đồ chạy đúng từ trái qua phải
    data = list(db["stats"].find({}, {"_id": 0}).sort("start_time", 1))
    return data

@app.get("/api/heatmap")
async def get_heatmap():
    """API trả về dữ liệu Heatmap từ MongoDB"""
    if db is None: return []
    # Collection heatmap: {x, y, value}
    # Spark Streaming mode 'complete' sẽ ghi lại toàn bộ state, 
    # nhưng mongo connector append. Ta cần lấy bản ghi mới nhất cho mỗi toạ độ hoặc aggregate.
    # Cách đơn giản nhất cho demo: Lấy hết
    data = list(db["heatmap"].find({}, {"_id": 0}))
    return data

@app.get("/api/clicks")
async def get_clicks():
    """API trả về dữ liệu Click từ MongoDB"""
    if db is None: return []
    # FIX: Sort theo số lượng click giảm dần để thấy phần tử được click nhiều nhất
    data = list(db["clicks"].find({}, {"_id": 0}).sort("click_count", -1))
    return data

@app.get("/api/click_coords")
async def get_click_coords():
    """API trả về dữ liệu tọa độ Click từ MongoDB"""
    if db is None: return []
    data = list(db["click_coords"].find({}, {"_id": 0}))
    return data

@app.get("/api/browsers")
async def get_browsers():
    """API trả về dữ liệu Browser từ MongoDB"""
    if db is None: return []
    # FIX: Sort theo số lượng user giảm dần
    data = list(db["browser_stats"].find({}, {"_id": 0}).sort("user_count", -1))
    return data

@app.get("/api/daily")
async def get_daily():
    """API trả về dữ liệu Daily từ MongoDB"""
    if db is None: return []
    # FIX: Sort theo ngày tăng dần
    data = list(db["daily_stats"].find({}, {"_id": 0}).sort("date", 1))
    return data

@app.get("/api/sessions")
async def get_sessions():
    """API trả về dữ liệu Session từ MongoDB (cho biểu đồ thời gian xem)"""
    if db is None: return []
    # FIX: Sort theo session mới nhất lên đầu
    data = list(db["session_metadata"].find({}, {"_id": 0}).sort("start_time", -1))
    return data

@app.post("/api/connect")
async def receive_data(data: List[MouseEvent], request: Request):
    # Kiem tra User-Agent tu header de phat hien Coc Coc
    user_agent = request.headers.get("user-agent", "").lower()
    sec_ch_ua = request.headers.get("sec-ch-ua", "").lower() # Header chứa thông tin brand thật

    logger.info(f"CHECK User-Agent: {user_agent}")
    logger.info(f"CHECK Sec-CH-UA: {sec_ch_ua}")

    is_coccoc = "coc_coc_browser" in user_agent or "coccoc" in user_agent or "coccoc" in sec_ch_ua

    cleaned = []
    sent_count = 0
    for item in data:
        r = item.model_dump()
        
        # Neu phat hien la Coc Coc thi ghi de lai truong browser
        if is_coccoc:
            r["browser"] = "Cốc Cốc"

        # Lọc dữ liệu
        if r["timestamp"] <= 0:
            continue

        cleaned.append(r)

        # Gửi lên Kafka
        if producer:
            try:
                producer.send("mouse", r)
                sent_count += 1
            except Exception as e:
                logger.error(f"Error sending to Kafka: {e}")

    logger.info(f"Nhận {len(data)} | Gửi Kafka: {sent_count}")
    return {"received": len(data), "stored": len(cleaned)}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8000)
