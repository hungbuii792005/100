from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from typing import List, Dict
from pydantic import BaseModel
from kafka import KafkaProducer
import json, os
from datetime import datetime
from hdfs import InsecureClient
import uuid

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
app.mount("/static", StaticFiles(directory="."), name="static")

# Kafka producer
producer = KafkaProducer(
    bootstrap_servers='127.0.0.1:9092',  # dùng localhost nếu có port mapping
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Ket noi den Hadoop HDFS that (WebHDFS)
# Thay 'localhost:9870' bang dia chi NameNode cua ban
try:
    hdfs_client = InsecureClient('http://localhost:9870', user='root')
    print("✅ Da ket noi WebHDFS")
except Exception as e:
    print(f"⚠️ Khong the ket noi HDFS: {e}")
    hdfs_client = None

# Thư mục lưu file
os.makedirs("analysis_results", exist_ok=True)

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

def save_result_json(records):
    with open("result.json", "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

def save_to_hdfs(records):
    if not records:
        return
    
    # Chuan bi noi dung file JSON
    data_str = ""
    for r in records:
        data_str += json.dumps(r, ensure_ascii=False) + "\n"

    date = datetime.now().strftime("%Y-%m-%d")
    # Duong dan tuyet doi tren HDFS (vi du: /user/data/...)
    hdfs_path = f"/user/data/user_behavior/date={date}/data_{uuid.uuid4()}.json"

    if hdfs_client:
        # Ghi truc tiep len HDFS
        with hdfs_client.write(hdfs_path, encoding='utf-8') as writer:
            writer.write(data_str)
    else:
        print("⚠️ HDFS Client chua san sang, khong the upload.")

@app.get("/")
async def read_root():
    return FileResponse("dashboard.html")

@app.get("/analytics")
async def analytics_dashboard():
    return FileResponse("analytics_dashboard.html")

@app.get("/test")
async def test_endpoint():
    return {
        "message": "Server is working",
        "analysis_files": os.listdir("analysis_results") if os.path.exists("analysis_results") else []
    }

@app.post("/api/connect")
async def receive_data(data: List[MouseEvent], request: Request):
    # Kiem tra User-Agent
    user_agent = request.headers.get("user-agent", "").lower()
    print(f"DEBUG User-Agent: {user_agent}") # In ra de kiem tra
    is_coccoc = "coc_coc_browser" in user_agent or "coccoc" in user_agent

    cleaned = []
    for item in data:
        r = item.dict()
        if is_coccoc:
            r["browser"] = "Cốc Cốc"
            
        if r["timestamp"] <= 0:
            continue
        if r["event_type"] == "mousemove" and r["extra"]["speed"] < 0.01:
            continue
        cleaned.append(r)

    # Lưu file cục bộ
    save_result_json(cleaned)
    save_to_hdfs(cleaned)

    # Gửi dữ liệu lên Kafka
    sent_count = 0
    for r in cleaned:
        try:
            producer.send("mouse", r)
            sent_count += 1
        except Exception as e:
            print(f"Lỗi gửi Kafka: {e} | Dữ liệu: {r}")
    producer.flush()

    print(f"Nhận {len(data)} | Lưu: {len(cleaned)} | Gửi Kafka: {sent_count}")
    return {"received": len(data), "stored": len(cleaned), "sent_to_kafka": sent_count}
