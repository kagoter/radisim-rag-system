import os
import logging
import json
from datetime import timedelta

import azure.functions as func
import psycopg2
from psycopg2.extras import RealDictCursor
import requests
from openai import AzureOpenAI
import re

app = func.FunctionApp()

def send_summary_to_web(alert_id: int, dept: str, time_code: str, summary_text: str) -> None:
    webhook_url = os.environ.get("WEB_DASHBOARD_ALERT_URL")
    if not webhook_url:
        logging.info("[webhook] WEB_DASHBOARD_ALERT_URL not set, skip")
        return

    payload = {
        "alert_id": alert_id,
        "dept": dept,
        "time_code": time_code,
        "summary_text": summary_text,
    }

    resp = requests.post(webhook_url, json=payload, timeout=10)
    resp.raise_for_status()

def extract_summary_only(text: str) -> str:
    if not text:
        return ""

    # "1) 요약" 다음부터 "2)" 전까지 추출
    pattern = r"1[\)\.]?\s*요약\s*(.*?)(?=\n\s*2[\)\.]|\Z)"
    m = re.search(pattern, text, flags=re.DOTALL)

    if m:
        return m.group(1).strip()

    # 혹시 형식이 다르면 첫 문단만 fallback
    parts = [p.strip() for p in text.split("\n\n") if p.strip()]
    return parts[0] if parts else text.strip()
# -----------------------------
# DB
# -----------------------------
def get_conn():
    return psycopg2.connect(os.environ["PG_CONN_STR"])


# -----------------------------
# RAG HTTP caller (Timer -> HTTP)"RAG_BASE_URL": "http://localhost:7071",
# -----------------------------
def get_rag_base_url() -> str:
    """
    로컬: local.settings.json의 RAG_BASE_URL 사용 (권장: http://localhost:7071)
    배포: WEBSITE_HOSTNAME 기반으로 자동 계산
    """
    base = os.environ.get("RAG_BASE_URL")
    if base:
        return base.rstrip("/")

    host = os.environ.get("WEBSITE_HOSTNAME")
    if host:
        return f"https://{host}"

    return "http://localhost:7071"


def call_rag_http(dept: str, time_code: str, question: str) -> dict:
    url = f"{get_rag_base_url()}/api/rag_answer"
    payload = {"dept": dept, "time_code": time_code, "question": question}

    r = requests.post(url, json=payload, timeout=30)
    r.raise_for_status()
    return r.json()


# -----------------------------
# Teams Webhook (Workflows) sender
# -----------------------------
def send_to_teams_webhook(dept: str, title: str, text: str):

    webhook_map = {
        "factory1": os.environ.get("TEAMS_WEBHOOK_FACTORY1"),
        "office": os.environ.get("TEAMS_WEBHOOK_OFFICE"),
        "logistics_center": os.environ.get("TEAMS_WEBHOOK_LOGISTICS_CENTER"),
        "dormitory": os.environ.get("TEAMS_WEBHOOK_DORMITORY"),
    }

    url = webhook_map.get(dept)

    if not url:
        raise ValueError(f"No webhook configured for dept={dept}")

    payload = {
        "message": f"{title}\n{text}"
    }

    r = requests.post(url, json=payload, timeout=15)

    if r.status_code >= 300:
        raise RuntimeError(f"Teams webhook failed: {r.status_code} {r.text}")

# =========================================================
# alert_queue 생성 로직 (eta_prediction -> alert_queue)
# 정책:
# - eta_prediction.time_code = 현재 단계 (DB 계산값 그대로 사용)
# - 현재 단계는 now()로 즉시 발송
# - 이전 단계는 생성 안 함
# - 이후 단계는 arrival_at 기준으로 scheduled_at 계산
# =========================================================

STAGE_ORDER = ["T-60", "T-30", "T-20", "T-10", "T-0", "T+30"]
# arrival_at 기준 오프셋(분)
STAGE_OFFSET_MIN = {
    "T-60": -60,
    "T-30": -30,
    "T-20": -20,
    "T-10": -10,
    "T-0": 0,
    "T+30": 30,
}


def _get_target_stages(current_time_code: str) -> list[str]:
    if current_time_code not in STAGE_ORDER:
        return []
    i = STAGE_ORDER.index(current_time_code)
    return STAGE_ORDER[i:]


def _fetch_depts(cur) -> list[str]:
    """
    common 제외한 부서만 대상으로 한다.
    """
    cur.execute(
        """
        SELECT DISTINCT dept
        FROM manual_section
        WHERE dept IS NOT NULL
          AND dept <> 'common'
        ORDER BY dept;
        """
    )
    return [r["dept"] for r in cur.fetchall()]


def build_alert_queue(cur, limit_predictions: int = 50) -> int:
    """
    새로운 eta_prediction(아직 큐가 없는 것)들을 찾아 alert_queue에 생성한다.
    반환값: 생성 시도 개수(대략)
    """
    depts = _fetch_depts(cur)
    if not depts:
        logging.warning("[queue_builder] no depts found (manual_section excluding common)")
        return 0

    # ✅ "prediction_id 기준으로 아직 큐가 한 번도 생성되지 않은 것"만 뽑는다
    # - time_code/eta_minutes/predicted_at이 있어야 스케줄 계산 가능
    cur.execute(
        """
        SELECT p.id,
            p.predicted_at,
            p.eta_seconds / 60.0 AS eta_minutes,
            p.time_code
        FROM eta_prediction p
        WHERE p.predicted_at IS NOT NULL
        AND p.eta_seconds IS NOT NULL
        AND p.time_code IS NOT NULL
        AND NOT EXISTS (
            SELECT 1 FROM alert_queue q WHERE q.prediction_id = p.id
        )
        ORDER BY p.predicted_at DESC
        LIMIT %s;
        """,
        (limit_predictions,),
    )
    preds = cur.fetchall()
    if not preds:
        return 0

    created_est = 0

    for p in preds:
        prediction_id = p["id"]
        predicted_at = p["predicted_at"]
        eta_minutes = float(p["eta_minutes"])
        current_stage = p["time_code"]

        stages = _get_target_stages(current_stage)
        if not stages:
            logging.warning(f"[queue_builder] unknown time_code='{current_stage}' (pred_id={prediction_id})")
            continue

        arrival_at = predicted_at + timedelta(minutes=eta_minutes)

        # 현재 시각(같은 트랜잭션에서 고정)
        cur.execute("SELECT now() AS nowts;")
        nowts = cur.fetchone()["nowts"]

        for dept in depts:
            for stage in stages:
                if stage == current_stage:
                    # ✅ 현재 단계는 즉시 발송
                    cur.execute(
                        """
                        INSERT INTO alert_queue (prediction_id, dept, time_code, scheduled_at, status)
                        VALUES (%s, %s, %s, %s, 'PENDING')
                        ON CONFLICT (prediction_id, dept, time_code) DO NOTHING;
                        """,
                        (prediction_id, dept, stage, nowts),
                    )
                else:
                    scheduled_at = arrival_at + timedelta(minutes=STAGE_OFFSET_MIN[stage])

                    # 혹시 계산상 과거면 즉시로 보정(안전장치)
                    if scheduled_at < nowts:
                        scheduled_at = nowts

                    cur.execute(
                        """
                        INSERT INTO alert_queue (prediction_id, dept, time_code, scheduled_at, status)
                        VALUES (%s, %s, %s, %s, 'PENDING')
                        ON CONFLICT (prediction_id, dept, time_code) DO NOTHING;
                        """,
                        (prediction_id, dept, stage, scheduled_at),
                    )

        created_est += len(depts) * len(stages)
        logging.info(
            f"[queue_builder] pred_id={prediction_id} current={current_stage} "
            f"arrival_at={arrival_at.isoformat()} created≈{len(depts) * len(stages)}"
        )

    return created_est


# -----------------------------
# Timer Trigger: (1) build queue (2) process due alerts
# -----------------------------
@app.timer_trigger(schedule="0 */1 * * * *", arg_name="mytimer", run_on_startup=True)
def alert_worker(mytimer: func.TimerRequest) -> None:
    logging.info("[alert_worker] tick")

    try:
        with get_conn() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                # 1) eta_prediction -> alert_queue 생성
                created_est = build_alert_queue(cur, limit_predictions=50)
                if created_est:
                    logging.info(f"[alert_worker] queue_created≈{created_est}")

                # 2) 지금 시각까지 도달한 PENDING 알림 가져오기
                cur.execute(
                    """
                    SELECT id, prediction_id, dept, time_code, scheduled_at
                    FROM alert_queue
                    WHERE status='PENDING'
                      AND scheduled_at <= now()
                    ORDER BY scheduled_at ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 20;
                    """
                )
                alerts = cur.fetchall()

                if not alerts:
                    logging.info("[alert_worker] no due alerts")
                    conn.commit()
                    return

                for a in alerts:
                    alert_id = a["id"]
                    prediction_id = a["prediction_id"]
                    dept = (a.get("dept") or "common")
                    time_code = a["time_code"]

                    try:
                        # 예측 데이터 조회 (로그/메시지 구성용)
                        cur.execute(
                            """
                            SELECT id,
                                plant_code AS genname,
                                predicted_at,
                                eta_seconds / 60.0 AS eta_minutes,
                                distance_km,
                                wind_dir_deg,
                                wind_speed_mps,
                                time_code
                            FROM eta_prediction
                            WHERE id=%s;
                            """,
                            (prediction_id,),
                        )
                        pred = cur.fetchone()
                        if not pred:
                            raise ValueError(f"eta_prediction id={prediction_id} not found")

                        logging.info(
                            f"[ALERT] alert_id={alert_id} dept={dept} time_code={time_code} "
                            f"plant={pred['genname']} dist={pred['distance_km']}km "
                            f"wind=({pred['wind_dir_deg']}deg, {pred['wind_speed_mps']}m/s) "
                            f"eta_initial={pred['eta_minutes']}"
                        )

                        # Timer -> HTTP로 RAG 호출
                        # Timer -> HTTP로 RAG 호출
                        question = f"{dept} {time_code} 단계에서 지금 즉시 해야 할 조치사항을 체크리스트로 정리해줘"
                        rag = call_rag_http(dept=dept, time_code=time_code, question=question)
                        rag_answer_text = rag.get("answer", "")
                        rag_sources = rag.get("sources", [])

                        logging.info(
                            f"[RAG] alert_id={alert_id} dept={dept} time_code={time_code} "
                            f"answer_len={len(rag_answer_text)} sources={len(rag_sources)}"
                        )

                        # ✅ 대시보드용 요약 추출
                        summary_text = extract_summary_only(rag_answer_text)

                        # ✅ 먼저 DB에 원문/요약 저장
                        cur.execute(
                            """
                            UPDATE alert_queue
                            SET message_text=%s,
                                summary_text=%s
                            WHERE id=%s;
                            """,
                            (rag_answer_text, summary_text, alert_id),
                        )

                        # ✅ Teams 발송은 기존처럼 전체 메시지
                        alert_intro = build_alert_intro(pred, dept, time_code)
                        final_alert_text = f"{alert_intro}\n{rag_answer_text}"

                        send_to_teams_webhook(
                            dept=dept,
                            title=f"[{dept}] {time_code} 대응 체크리스트",
                            text=final_alert_text
                        )
                        send_summary_to_web(
                            alert_id=alert_id,
                            dept=dept,
                            time_code=time_code,
                            summary_text=summary_text,
                        )

                        # 성공 처리
                        cur.execute(
                            """
                            UPDATE alert_queue
                            SET status='SENT', sent_at=now(), error_message=NULL
                            WHERE id=%s;
                            """,
                            (alert_id,),
                        )

                    except Exception as inner_e:
                        logging.exception(f"[alert_worker] failed alert_id={alert_id}")
                        cur.execute(
                            """
                            UPDATE alert_queue
                            SET status='FAILED', error_message=%s
                            WHERE id=%s;
                            """,
                            (str(inner_e)[:1000], alert_id),
                        )

                conn.commit()

    except Exception:
        logging.exception("[alert_worker] fatal error")


# -----------------------------
# Azure OpenAI (RAG internals)
# -----------------------------
def get_aoai_client():
    return AzureOpenAI(
        azure_endpoint=os.environ["AZURE_OPENAI_ENDPOINT"],
        api_key=os.environ["AZURE_OPENAI_API_KEY"],
        api_version=os.environ["AZURE_OPENAI_API_VERSION"],
    )


def embed_text(client: AzureOpenAI, text: str):
    emb_model = os.environ["AZURE_OPENAI_EMBED_DEPLOYMENT"]
    r = client.embeddings.create(model=emb_model, input=text)
    return r.data[0].embedding


def retrieve_manual(conn, dept: str, time_code: str, q_emb: list[float], k: int = 6):
    vec = "[" + ",".join(f"{x:.8f}" for x in q_emb) + "]"

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT title, content, dept, time_code,
                   (embedding <=> %s::vector) AS distance
            FROM manual_section
            WHERE (dept = %s AND time_code = %s)
               OR (dept = 'common' AND time_code = 'ALL')
            ORDER BY embedding <=> %s::vector
            LIMIT %s
            """,
            (vec, dept, time_code, vec, k),
        )
        return cur.fetchall()


def generate_answer(client: AzureOpenAI, dept: str, time_code: str, question: str, contexts):
    chat_model = os.environ["AZURE_OPENAI_CHAT_DEPLOYMENT"]

    ctx_text = "\n\n---\n\n".join(
        [f"[{r[2]} {r[3]}] {r[0]}\n{r[1]}" for r in contexts]
    )

    system = f"""
너는 현장 운영 안전 안내 도우미다.
답변은 제공된 Context에 포함된 내용만 사용해서 작성한다.
추측하거나 새로운 정보를 추가하지 않는다.
질문이 모호하더라도 '{dept} {time_code}' 단계에서 참고할 수 있는 운영 안내를 정리한다.
Context에 없는 내용은 '누락' 또는 '없음'으로 표시한다.

답변 원칙:
- 차분하고 중립적인 표현 사용
- 과도하게 자극적이거나 위험을 강조하는 표현 금지
- 실무자가 바로 확인할 수 있는 절차와 점검 항목 위주로 작성
- 짧고 명확한 안내 문장 사용
- 공격적이거나 위협적으로 들리는 표현 금지

출력 형식:
1) 요약(2~3줄)
2) 즉시 확인 사항(불릿 5~10개)
3) 담당/통보(있으면)
4) 추가 확인 필요 사항(없으면 '없음')
"""

    user = f"""
부서: {dept}
단계: {time_code}
질문: {question}

아래 참고 문서를 바탕으로, 현재 단계에서 확인하거나 수행해야 할 운영 안내를 정리해줘.
위험을 과장하지 말고, 절차와 점검 중심으로 설명해줘.

[Context]
{ctx_text}
"""

    r = client.chat.completions.create(
        model=chat_model,
        messages=[
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
        temperature=0.2,
    )
    return r.choices[0].message.content.strip()


# -----------------------------
# HTTP Trigger: /api/rag_answer
# -----------------------------
@app.route(route="rag_answer", methods=["POST"], auth_level=func.AuthLevel.ANONYMOUS)
def rag_answer(req: func.HttpRequest) -> func.HttpResponse:
    try:
        body = req.get_json()
    except Exception:
        return func.HttpResponse("Invalid JSON", status_code=400)

    dept = body.get("dept")
    time_code = body.get("time_code")
    question = body.get("question")

    if not dept or not time_code or not question:
        return func.HttpResponse("Required: dept, time_code, question", status_code=400)

    try:
        client = get_aoai_client()
        with get_conn() as conn:
            q_emb = embed_text(client, question)
            rows = retrieve_manual(conn, dept, time_code, q_emb, k=6)
            answer = generate_answer(client, dept, time_code, question, rows)

        resp = {
            "answer": answer,
            "sources": [
                {"dept": r[2], "time_code": r[3], "title": r[0], "distance": float(r[4])}
                for r in rows
            ],
        }

        return func.HttpResponse(
            json.dumps(resp, ensure_ascii=False),
            status_code=200,
            headers={"Content-Type": "application/json; charset=utf-8"},
        )

    except Exception as e:
        logging.exception("[rag_answer] failed")
        return func.HttpResponse(str(e), status_code=500)


# -----------------------------
# HTTP Trigger: /api/test_teams
# -----------------------------
@app.route(route="test_teams", methods=["POST"], auth_level=func.AuthLevel.ANONYMOUS)
def test_teams(req: func.HttpRequest) -> func.HttpResponse:
    try:
        body = req.get_json()
    except Exception:
        return func.HttpResponse("Invalid JSON", status_code=400)

    title = body.get("title", "Radisim Teams Test")
    text = body.get("text", "Hello Teams")
    dept = body.get("dept")  # 예: factory1 / office / logistics_center / dormitory

    try:
        send_to_teams_webhook(dept=dept, title=title, text=text)
        return func.HttpResponse("OK", status_code=200)
    except Exception as e:
        logging.exception("[test_teams] failed")
        return func.HttpResponse(str(e), status_code=500)
    


## 테스트
CHANNEL_ID_TO_DEPT = {
    "19:ohZ-fGGVSJgRBb3jMlU756CTejp7gJGWRTuP6p08nUk1@thread.tacv2": "factory1",
    "19:9c10cf725dcf433dae66ee0dcfa38489@thread.tacv2": "dormitory",
    "19:08629c816c244bf89409e3f0756fd184@thread.tacv2": "logistics_center",
    "19:07682ec1861e439798622c385f3e27d1@thread.tacv2": "office",
}
def get_current_time_code(cur, dept: str):
    # 1. 해당 부서의 가장 최신 prediction_id 찾기
    cur.execute(
        """
        SELECT prediction_id
        FROM alert_queue
        WHERE dept = %s
        ORDER BY prediction_id DESC
        LIMIT 1;
        """,
        (dept,),
    )
    pred_row = cur.fetchone()
    if not pred_row:
        return None

    prediction_id = pred_row["prediction_id"]

    # 2. 그 prediction 안에서 현재 시각까지 도달한 가장 최근 단계 찾기
    cur.execute(
        """
        SELECT time_code, scheduled_at
        FROM alert_queue
        WHERE dept = %s
          AND prediction_id = %s
          AND scheduled_at <= now()
        ORDER BY scheduled_at DESC
        LIMIT 1;
        """,
        (dept, prediction_id),
    )
    row = cur.fetchone()
    if row:
        return row["time_code"]

    # 3. 아직 시작 전이면 가장 가까운 미래 단계 반환
    cur.execute(
        """
        SELECT time_code, scheduled_at
        FROM alert_queue
        WHERE dept = %s
          AND prediction_id = %s
        ORDER BY scheduled_at ASC
        LIMIT 1;
        """,
        (dept, prediction_id),
    )
    row = cur.fetchone()
    return row["time_code"] if row else None
def get_current_status_info(cur, dept: str):
    # 1. 해당 부서의 가장 최신 prediction_id 찾기
    cur.execute(
        """
        SELECT prediction_id
        FROM alert_queue
        WHERE dept = %s
        ORDER BY prediction_id DESC
        LIMIT 1;
        """,
        (dept,),
    )
    pred_row = cur.fetchone()
    if not pred_row:
        return None

    prediction_id = pred_row["prediction_id"]

    # 2. eta_prediction 정보 가져오기
    cur.execute(
        """
        SELECT id,
            predicted_at,
            eta_seconds / 60.0 AS eta_minutes
        FROM eta_prediction
        WHERE id = %s
        LIMIT 1;
        """,
        (prediction_id,),
    )
    pred = cur.fetchone()
    if not pred:
        return None

    # 3. 현재 단계 찾기
    cur.execute(
        """
        SELECT time_code, scheduled_at
        FROM alert_queue
        WHERE dept = %s
          AND prediction_id = %s
          AND scheduled_at <= now()
        ORDER BY scheduled_at DESC
        LIMIT 1;
        """,
        (dept, prediction_id),
    )
    row = cur.fetchone()
    if row:
        current_time_code = row["time_code"]
    else:
        # 아직 시작 전이면 가장 가까운 미래 단계
        cur.execute(
            """
            SELECT time_code, scheduled_at
            FROM alert_queue
            WHERE dept = %s
              AND prediction_id = %s
            ORDER BY scheduled_at ASC
            LIMIT 1;
            """,
            (dept, prediction_id),
        )
        row = cur.fetchone()
        current_time_code = row["time_code"] if row else None

    if not current_time_code:
        return None

    # 4. DB 기준 현재 시각도 같이 가져오기
    cur.execute("SELECT now() AS nowts;")
    nowts = cur.fetchone()["nowts"]

    return {
        "prediction_id": prediction_id,
        "predicted_at": pred["predicted_at"],
        "eta_minutes": float(pred["eta_minutes"]),
        "time_code": current_time_code,
        "nowts": nowts,
    }

def build_status_comment(dept: str, status_info: dict) -> str:
    predicted_at = status_info["predicted_at"]
    eta_minutes = status_info["eta_minutes"]
    time_code = status_info["time_code"]
    nowts = status_info["nowts"]

    # UTC -> KST
    now_kst = nowts + timedelta(hours=9)
    arrival_at = predicted_at + timedelta(minutes=eta_minutes)
    arrival_kst = arrival_at + timedelta(hours=9)

    remain_sec = int((arrival_at - nowts).total_seconds())
    remain_min = max(0, remain_sec // 60)

    now_str = now_kst.strftime("%H:%M")
    arrival_str = arrival_kst.strftime("%H:%M")

    return (
        "[방사선 확산 대응 안내]\n\n"
        f"현재 시각: {now_str}\n"
        f"예상 도달 시각: {arrival_str} (약 {remain_min}분 후)\n"
        f"현재 대응 단계: {time_code}\n"
        f"대상 부서: {dept}\n\n"
        "현재 단계 기준 대응 매뉴얼을 다시 안내드립니다.\n"
    )

STAGE_REMAIN_MIN = {
    "T-60": 60,
    "T-30": 30,
    "T-20": 20,
    "T-10": 10,
    "T-0": 0,
    "T+30": -30
}
def build_alert_intro(pred: dict, dept: str, time_code: str) -> str:
    predicted_at = pred["predicted_at"]
    eta_minutes = float(pred["eta_minutes"])

    now_kst = predicted_at + timedelta(hours=9)
    arrival_at = predicted_at + timedelta(minutes=eta_minutes)
    arrival_kst = arrival_at + timedelta(hours=9)

    remain_min = STAGE_REMAIN_MIN.get(time_code)

    if remain_min > 0:
        remain_text = f"약 {remain_min}분 후"
    elif remain_min == 0:
        remain_text = "도달 예상"
    else:
        remain_text = f"도달 후 약 {abs(remain_min)}분 경과"

    genname = pred.get("genname") or "-"
    wind_dir = pred.get("wind_dir_deg")
    wind_speed = pred.get("wind_speed_mps")

    wind_dir_text = f"{wind_dir}°" if wind_dir is not None else "-"
    wind_speed_text = f"{wind_speed} m/s" if wind_speed is not None else "-"

    now_str = now_kst.strftime("%H:%M")
    arrival_str = arrival_kst.strftime("%H:%M")

    return (
        "방사선 확산 대응 알림\n\n"

        "예측 정보에 따라 대응 단계가 설정되었습니다.\n\n"

        f"발전소: {genname}\n\n"
        f"예상 도달 시각: {arrival_str} ({remain_text})\n\n"
        f"현재 풍향: {wind_dir_text}\n\n"
        f"현재 풍속: {wind_speed_text}\n\n"
        f"현재 대응 단계: {time_code}\n\n"
        f"대상 부서: {dept}\n\n"

        "현장 담당자는 아래 대응 매뉴얼을 확인하고 필요한 조치를 진행해 주세요.\n"
    )


def get_bot_access_token() -> str:
    app_id = os.environ["MICROSOFT_APP_ID"]
    app_password = os.environ["MICROSOFT_APP_PASSWORD"]
    tenant_id = os.environ.get("MICROSOFT_APP_TENANT_ID", "").strip()

    if tenant_id:
        token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    else:
        token_url = "https://login.microsoftonline.com/botframework.com/oauth2/v2.0/token"

    data = {
        "grant_type": "client_credentials",
        "client_id": app_id,
        "client_secret": app_password,
        "scope": "https://api.botframework.com/.default",
    }

    resp = requests.post(token_url, data=data, timeout=20)
    resp.raise_for_status()
    token = resp.json()["access_token"]
    return token


def send_teams_reply(activity: dict, text: str) -> None:
    token = get_bot_access_token()

    service_url = activity["serviceUrl"].rstrip("/")
    conversation_id = activity["conversation"]["id"]
    incoming_activity_id = activity["id"]

    url = f"{service_url}/v3/conversations/{conversation_id}/activities/{incoming_activity_id}"

    reply_activity = {
        "type": "message",
        "conversation": activity["conversation"],
        "from": activity["recipient"],     # bot
        "recipient": activity["from"],     # user
        "replyToId": incoming_activity_id,
        "locale": activity.get("locale", "ko-KR"),
        "text": text,
    }

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    resp = requests.post(url, headers=headers, json=reply_activity, timeout=20)
    if not resp.ok:
        logging.error("[teams_reply] status=%s body=%s", resp.status_code, resp.text)
        resp.raise_for_status()

    logging.info("[teams_reply] reply sent successfully")



def get_exception_by_issue(conn, issue: str):
    sql = """
    SELECT content
    FROM manual_section
    WHERE section_type = 'exception'
      AND issue = %s
    ORDER BY updated_at DESC
    LIMIT 1
    """

    with conn.cursor() as cur:
        cur.execute(sql, (issue,))
        row = cur.fetchone()

    if row:
        return row[0]

    return None

def search_exception_by_embedding(client, conn, question: str):
    q_emb = embed_text(client, question)
    vector = "[" + ",".join(str(x) for x in q_emb) + "]"

    sql = """
    SELECT content, issue, 1 - (embedding <=> %s::vector) AS score
    FROM manual_section
    WHERE section_type = 'exception'
    ORDER BY embedding <=> %s::vector
    LIMIT 1
    """

    with conn.cursor() as cur:
        cur.execute(sql, (vector, vector))
        row = cur.fetchone()

    if row:
        content, issue, score = row
        return {
            "content": content,
            "issue": issue,
            "score": score
        }

    return None

def classify_issue_from_question(question: str):
    q = question.lower()

    issue_keywords = {
        "ppe_shortage": ["ppe", "보호구", "방호복", "마스크", "kf94", "n95", "장갑", "보안경"],
        "power_outage": ["정전", "전기", "전원", "비상전원", "발전기", "ups", "전력"],
        "comms_outage": ["통신", "무전", "인터넷", "메신저", "연락 안", "연락두절", "전화 안"],
        "access_control_failure": ["출입문", "셔터", "잠금", "출입 통제", "통제 실패", "문이 안닫", "문이 안 잠", "차단 안됨"],
    }

    for issue, keywords in issue_keywords.items():
        for kw in keywords:
            if kw in q:
                return issue

    return None


def answer_exception_question(client, conn, question: str):
    # 1) 키워드 우선
    issue = classify_issue_from_question(question)

    if issue:
        content = get_exception_by_issue(conn, issue)
        if content:
            return generate_exception_answer(client, question, content)

    # 2) fallback 임베딩 검색
    result = search_exception_by_embedding(client, conn, question)
    if result:
        if result["score"] >= 0.75:
            return generate_exception_answer(client, question, result["content"])

    # 3) 못 찾은 경우
    return "관련 예외 대응 매뉴얼을 찾지 못했습니다."

def generate_exception_answer(client, question: str, manual_content: str):
    chat_model = os.environ["AZURE_OPENAI_CHAT_DEPLOYMENT"]

    system = """
너는 방사능 비상 대응 예외 상황 매뉴얼 어시스턴트다.
반드시 제공된 매뉴얼 내용만 기준으로 답변하라.
사용자에게 바로 전달할 수 있게 짧고 명확하게 정리하라.
다음 형식으로 답변하라:

[예외 상황 대응]
- 현재 상황 판단
- 즉시 해야 할 일
- 금지사항
"""

    user = f"""
질문:
{question}

매뉴얼:
{manual_content}
"""

    r = client.chat.completions.create(
        model=chat_model,
        messages=[
            {"role": "system", "content": system},
            {"role": "user", "content": user}
        ],
        temperature=0.2
    )

    return r.choices[0].message.content.strip()


@app.route(route="messages", methods=["POST"], auth_level=func.AuthLevel.ANONYMOUS)
def messages(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Teams bot message received")

    try:
        body = req.get_json()
        logging.info(f"Bot payload: {json.dumps(body, ensure_ascii=False)}")

        raw_text = (body.get("text") or "").strip()
        logging.info(f"[messages] raw_text = {raw_text}")

        channel_id = (
            body.get("channelData", {}).get("channel", {}).get("id")
            or body.get("channelData", {}).get("teamsChannelId")
            or ""
        )
        logging.info(f"[messages] channel_id = {channel_id}")

        dept = CHANNEL_ID_TO_DEPT.get(channel_id)
        logging.info(f"[messages] dept = {dept}")

        sender_role = (body.get("from", {}) or {}).get("role", "")
        if sender_role == "bot":
            return func.HttpResponse(
                json.dumps({"ok": True}, ensure_ascii=False),
                mimetype="application/json",
                status_code=200
            )

        user_text = re.sub(r"<at>.*?</at>", "", raw_text).strip()
        user_text = user_text.replace("\u00a0", " ").strip()
        logging.info(f"[messages] cleaned_text = {user_text}")

        if not user_text.startswith("/질문"):
            logging.info("[messages] command not matched")
            send_teams_reply(
                body,
                "질문은 /질문 으로 시작해 주세요. 예: /질문 지금 뭐 해야해?"
            )
            return func.HttpResponse(
                json.dumps({"ok": True}, ensure_ascii=False),
                mimetype="application/json",
                status_code=200
            )

        question = user_text[len("/질문"):].strip()
        logging.info(f"[messages] parsed question = {question}")

        if not question:
            send_teams_reply(body, "질문 내용을 함께 입력해 주세요. 예: /질문 방호복이 부족해")
            return func.HttpResponse(
                json.dumps({"ok": True}, ensure_ascii=False),
                mimetype="application/json",
                status_code=200
            )

        if not dept:
            send_teams_reply(body, "이 채널은 아직 부서 매핑이 설정되지 않았어요.")
            return func.HttpResponse(
                json.dumps({"ok": True}, ensure_ascii=False),
                mimetype="application/json",
                status_code=200
            )

        # ✅ 예외 여부를 먼저 판단
        exception_issue = classify_issue_from_question(question)
        logging.info(f"[messages] exception_issue = {exception_issue}")

        with get_conn() as conn:
            # 1) 예외 질문이면 현재 단계 정보 없이 바로 답변
            if exception_issue:
                client = get_aoai_client()
                answer_text = answer_exception_question(client, conn, question)

            # 2) 일반 질문이면 현재 단계 정보 조회 후 기존 RAG 사용
            else:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    status_info = get_current_status_info(cur, dept)

                if not status_info:
                    send_teams_reply(body, f"{dept}의 현재 단계 정보를 찾지 못했어요.")
                    return func.HttpResponse(
                        json.dumps({"ok": True}, ensure_ascii=False),
                        mimetype="application/json",
                        status_code=200
                    )

                time_code = status_info["time_code"]
                logging.info(f"[messages] current time_code = {time_code}")

                rag = call_rag_http(dept=dept, time_code=time_code, question=question)
                rag_answer = rag.get("answer", "").strip()

                if not rag_answer:
                    rag_answer = f"{dept} {time_code} 기준 답변을 만들지 못했어요."

                status_comment = build_status_comment(dept, status_info)
                answer_text = f"{status_comment}\n{rag_answer}"

        send_teams_reply(body, answer_text)

        return func.HttpResponse(
            json.dumps({"ok": True}, ensure_ascii=False),
            mimetype="application/json",
            status_code=200
        )

    except Exception as e:
        logging.exception("messages function failed")

        try:
            body = req.get_json()
            send_teams_reply(body, f"오류 발생: {str(e)}")
        except Exception:
            logging.exception("[messages] failed to send error reply")

        return func.HttpResponse(
            json.dumps({"error": str(e)}, ensure_ascii=False),
            mimetype="application/json",
            status_code=500
        )