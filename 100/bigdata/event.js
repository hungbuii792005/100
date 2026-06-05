// event.js - Mouse & Click Tracking Optimized

// ---- Cấu hình server ----
const API_URL = "http://127.0.0.1:8000/api/connect"; // đổi nếu cần
let dataset = [];

// ---- Session & User ID ----
function getUserId() {
    let uid = localStorage.getItem("tracking_user_id");
    if (!uid) {
        uid = "user_" + Date.now() + "_" + Math.random().toString(36).substr(2, 9);
        localStorage.setItem("tracking_user_id", uid);
    }
    return uid;
}
const userId = getUserId();

let sessionId = sessionStorage.getItem("tracking_session_id");
if (!sessionId) {
    sessionId = "sess_" + Date.now() + "_" + Math.random().toString(36).substr(2);
    sessionStorage.setItem("tracking_session_id", sessionId);
}

// ---- Browser & Device Info ----
function getBrowser() {
    const ua = navigator.userAgent.toLowerCase();
    console.log("🔍 User Agent detected:", ua); // Mở F12 -> Console để xem dòng này

    if (ua.includes("coccoc") || ua.includes("coc_coc_browser") || ua.includes("corom")) return "Cốc Cốc";
    if (ua.includes("edg")) return "Edge";
    if (ua.includes("chrome")) return "Chrome";
    if (ua.includes("firefox")) return "Firefox";
    if (ua.includes("safari") && !ua.includes("chrome")) return "Safari";
    return "Other";
}
function getDeviceType() {
    return /Mobi|Android/i.test(navigator.userAgent) ? "mobile" : "desktop";
}

// ---- Mouse Tracking ----
let lastX = 0;
let lastY = 0;
let lastTime = Date.now();

function recordEvent(eventType, event) {
    let targetInfo = "";
    if (event.target) {
        targetInfo = (event.target.tagName || "") +
                     (event.target.id ? "#" + event.target.id : "") +
                     (event.target.className ? "." + event.target.className : "");
    }

    const now = Date.now();
    let speed = 0;
    let pauseDuration = 0;

    if (lastTime > 0 && eventType === "mousemove") {
        const dt = now - lastTime;
        if (dt > 0) {
            const dx = (event.pageX || 0) - lastX;
            const dy = (event.pageY || 0) - lastY;
            const distance = Math.sqrt(dx*dx + dy*dy);
            speed = distance / dt;
            pauseDuration = dt;
        }
    }

    lastX = event.pageX || 0;
    lastY = event.pageY || 0;
    lastTime = now;

    const data = {
        event_id: crypto.randomUUID ? crypto.randomUUID() : 'evt_' + now + '_' + Math.random().toString(36).substr(2,9),
        session_id: sessionId,
        user_id: userId,
        timestamp: now,
        event_type: eventType,
        page_url: window.location.pathname,
        x: event.pageX || 0,
        y: event.pageY || 0,
        target_element: targetInfo,
        screen_width: window.screen.width,
        screen_height: window.screen.height,
        viewport: {
            width: window.innerWidth,
            height: window.innerHeight
        },
        device_type: getDeviceType(),
        browser: getBrowser(),
        extra: {
            speed: parseFloat(speed.toFixed(4)),
            pause_duration: pauseDuration
        },
        meta: {
            user_agent: navigator.userAgent
        }
    };

    dataset.push(data);
}

// ---- Event Listeners ----
document.addEventListener("click", (e) => {
    console.log(`🖱️ Clicked at: X=${e.pageX}, Y=${e.pageY}`);
    recordEvent("click", e);
});

let lastMoveTime = 0;
document.addEventListener("mousemove", (e) => {
    const now = Date.now();
    if (now - lastMoveTime >= 200) {  // giới hạn gửi 1 event/200ms
        recordEvent("mousemove", e);
        lastMoveTime = now;
    }
});

// ---- Send data to server ----
async function sendDataToServer() {
    if (dataset.length === 0) return;

    const payload = [...dataset];
    dataset = []; // Xóa tạm thời để nhận event mới

    try {
        const response = await fetch(API_URL, {
            method: "POST",
            headers: {"Content-Type": "application/json"},
            body: JSON.stringify(payload)
        });

        if (response.ok) {
            console.log(`✅ Đã gửi batch: ${payload.length} dòng`);
        } else {
            console.error("❌ Lỗi server:", response.status);
            // Khôi phục dữ liệu nếu lỗi server
            dataset = [...payload, ...dataset];
        }
    } catch (err) {
        console.error("❌ Không kết nối được server:", err);
        // Khôi phục dữ liệu nếu lỗi mạng
        dataset = [...payload, ...dataset];
    }
}

// Gửi mỗi 3 giây
setInterval(sendDataToServer, 3000);

// Gửi trước khi unload page
window.addEventListener("beforeunload", () => sendDataToServer());
