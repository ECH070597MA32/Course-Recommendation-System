import os
import json
import time
from pathlib import Path

import streamlit as st
from kafka import KafkaProducer

# =========================
# Config (match your producer/consumer)
# =========================
ARTIFACT_DIR = os.environ.get("ARTIFACT_DIR", "/tmp/recsys-artifacts")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_NAME = os.environ.get("KAFKA_TOPIC", "mooc-events")

IDS_MAPPING_PATH = os.path.join(ARTIFACT_DIR, "ids_mapping.json")
RECOMMENDATIONS_PATH = os.path.join(ARTIFACT_DIR, "realtime_recommendations.json")

ACTIONS = [
    "action_play_video", "action_pause_video", "action_seek_video",
    "action_stop_video", "action_problem_check", "action_problem_check_correct",
    "action_problem_check_incorrect", "action_click_forum", "action_create_comment",
    "action_click_courseware", "action_close_courseware", "action_load_video",
    "action_click_about", "action_click_progress",
]

st.set_page_config(page_title="MOOC Recsys (Kafka + Streamlit)", layout="wide")

# =========================
# Helpers
# =========================
@st.cache_data(show_spinner=False)
def load_ids_mapping(path: str):
    p = Path(path)
    if not p.exists():
        return [], []
    with p.open("r", encoding="utf-8") as f:
        data = json.load(f)
    return data.get("users", []), data.get("courses", [])

@st.cache_resource(show_spinner=False)
def get_producer():
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        retries=5,
        retry_backoff_ms=1000,
    )

def send_event(producer: KafkaProducer, username: str, course_id: str, action: str):
    event = {
        "username": username,
        "course_id": course_id,
        "action": action,
        "timestamp": time.time(),
    }
    producer.send(TOPIC_NAME, value=event)
    producer.flush()
    return event

def read_recommendations():
    p = Path(RECOMMENDATIONS_PATH)
    if not p.exists():
        return None
    try:
        with p.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None

def wait_for_fresh_result(target_user: str, target_course: str, min_ts: float, timeout_sec: int = 8):
    """Poll JSON written by consumer until:
       - same user + same current_course
       - timestamp >= min_ts
    """
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        data = read_recommendations()
        if data:
            if str(data.get("user_id")) == str(target_user) and str(data.get("current_course")) == str(target_course):
                if float(data.get("timestamp", 0)) >= float(min_ts):
                    return data
        time.sleep(0.4)
    return None

# =========================
# UI
# =========================
st.title("🎓 Course Recommendation (Kafka → Consumer → Streamlit)")
st.caption(
    "UI gửi event vào Kafka, Consumer xử lý và ghi realtime_recommendations.json, Streamlit đọc lại để hiển thị."
)

users, courses = load_ids_mapping(IDS_MAPPING_PATH)

left, right = st.columns([1, 2], gap="large")

with left:
    st.subheader("1) Chọn dữ liệu đầu vào")

    if not users or not courses:
        st.warning(
            f"Không thấy `{IDS_MAPPING_PATH}`. Hãy đảm bảo bạn đã chạy train_module.py để sinh ids_mapping.json "
            f"và ARTIFACT_DIR đang đúng: `{ARTIFACT_DIR}`."
        )

    username = st.selectbox("👤 User", users if users else ["demo_user"])
    course_id = st.selectbox("📚 Course hiện tại", courses if courses else ["demo_course"])
    action = st.selectbox("🧩 Hành động", ACTIONS, index=0)

    st.markdown("---")
    st.subheader("2) Gửi event")

    send_btn = st.button("🚀 Send event to Kafka", type="primary", use_container_width=True)

    st.markdown("**Kafka:** `" + KAFKA_BOOTSTRAP + "`")
    st.markdown("**Topic:** `" + TOPIC_NAME + "`")
    st.markdown("**Artifacts:** `" + ARTIFACT_DIR + "`")

with right:
    st.subheader("📈 Kết quả realtime từ Consumer")

    placeholder = st.empty()

    if send_btn:
        try:
            producer = get_producer()
        except Exception as e:
            st.error(f"Không tạo được KafkaProducer: {e}")
            st.stop()

        t0 = time.time()
        try:
            event = send_event(producer, username, course_id, action)
            st.success(f"Đã gửi event: {event}")
        except Exception as e:
            st.error(f"Gửi Kafka fail: {e}")
            st.stop()

        with st.spinner("Đang đợi Consumer xử lý & cập nhật realtime_recommendations.json..."):
            data = wait_for_fresh_result(username, course_id, min_ts=t0, timeout_sec=10)

        if not data:
            st.warning(
                "Chưa thấy kết quả mới trong JSON (timeout). "
                "Kiểm tra Consumer đang chạy và đang ghi file realtime_recommendations.json."
            )
        else:
            # Interpret your consumer output
            status = data.get("status", "N/A")
            pass_prob = data.get("current_pass_prob", None)  # consumer uses pass probability (%)
            recs = data.get("recommendations", [])

            c1, c2, c3 = st.columns(3)
            c1.metric("User", str(data.get("user_id")))
            c2.metric("Course hiện tại", str(data.get("current_course")))
            c3.metric("% hoàn thành/đạt (ước lượng)", f"{pass_prob}%" if pass_prob is not None else "N/A")

            st.write(f"**Trạng thái:** {status}")
            st.write(f"**Event count:** {data.get('event_count', 'N/A')}")

            st.markdown("### 💡 Top 5 khoá học gợi ý")
            if recs:
                # Make a nice table
                rows = []
                for r in recs:
                    rows.append({
                        "Rank": r.get("rank"),
                        "Course": r.get("course_id"),
                        "Pass chance (%)": r.get("pass_chance"),
                        "Type": "Retake ⚠️" if r.get("is_retake") else "New 🆕"
                    })
                st.dataframe(rows, use_container_width=True, hide_index=True)
            else:
                st.info("Consumer đang 'Gathering data...' (chưa đủ tín hiệu để gợi ý).")

    else:
        # Show latest available (if any)
        latest = read_recommendations()
        if latest:
            st.info("Đang hiển thị kết quả gần nhất từ Consumer (chưa gửi event mới).")
            st.json(latest)
        else:
            st.info("Chưa có dữ liệu. Hãy gửi event hoặc chạy consumer để tạo realtime_recommendations.json.")
