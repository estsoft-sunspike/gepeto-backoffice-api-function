from bson import ObjectId
from pymongo.errors import DuplicateKeyError, BulkWriteError
from datetime import datetime, timezone, timedelta
from typing import Dict, Tuple, Optional
from dto.promotion import CreatePromotionCodeRequest
from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from datetime import date
from typing import Any
from urllib.parse import quote

import json
import string
import secrets
import azure.functions as func
import motor.motor_asyncio as motor
import traceback
import logging
import os
import csv
import io
import re

# ---- FastAPI app (docs 표시 옵션 안전 처리) ----
if os.getenv("SHOWS_DOCS", "").upper() == "SHOW":
    fast_app = FastAPI(title="QA CSV Exporter")
else:
    fast_app = FastAPI(docs_url=None, redoc_url=None)

# ---- CORS ----
origins = [
    "http://localhost:3000",
    "http://localhost:3001",
    "http://localhost",
]
fast_app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

app = func.AsgiFunctionApp(app=fast_app,
                           http_auth_level=func.AuthLevel.ANONYMOUS)

# ---- Mongo ----
client = motor.AsyncIOMotorClient(os.environ["MONGO_URL"])
db = client[os.environ.get("MAIN_DATABASE_NAME", "alan")]
analytics_db = client[os.environ.get("ANALYTICS_DATABASE_NAME", "analytics")]  # 미사용이면 제거 가능

# ---- Core logic ----
async def export_qa_csv_by_date(date: str) -> Tuple[str, bytes]:
    # 1) 날짜 파싱 + 15:00 UTC 고정
    try:
        today = datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date. Use YYYY-MM-DD.")
    today = today.replace(hour=15, minute=0, second=0, microsecond=0)

    # 2) 하루치 데이터 조회 (user_id까지 포함)
    data = await db.messages.find(
        {
            "persona_id": ObjectId("67a8266697ac2b9de6c51edf"),
            "created_at": {"$gte": today - timedelta(days=1), "$lt": today},
        },
        projection={"_id": 0, "request_id": 1, "user_role": 1, "content": 1, "created_at": 1, "user_id": 1},
    ).to_list(length=None)

    # 3) request_id별 Q/A 매핑 (+ 질문자의 user_id 보존)
    grouped: Dict[str, Dict[str, Optional[str]]] = {}
    for doc in data:
        rid = str(doc.get("request_id"))
        role_in_msg = (doc.get("user_role") or "").lower()
        content = doc.get("content") or ""
        uid = doc.get("user_id")

        if rid not in grouped:
            grouped[rid] = {"question": None, "answer": None, "asker_user_id": None}

        if role_in_msg == "user" and grouped[rid]["question"] is None:
            grouped[rid]["question"] = content
            grouped[rid]["asker_user_id"] = uid
        elif role_in_msg == "assistant" and grouped[rid]["answer"] is None:
            grouped[rid]["answer"] = content

    # 4) 질문자 user_id만 모아서 users.role 로딩
    def to_object_id(x):
        if isinstance(x, ObjectId):
            return x
        if isinstance(x, str) and re.fullmatch(r"[0-9a-fA-F]{24}", x):
            try:
                return ObjectId(x)
            except Exception:
                return None
        return None

    asker_ids = [g["asker_user_id"] for g in grouped.values() if g.get("asker_user_id") is not None]
    obj_ids = list({to_object_id(x) for x in asker_ids if to_object_id(x) is not None})

    users_map: Dict[ObjectId, str] = {}
    if obj_ids:
        users = await db.users.find({"_id": {"$in": obj_ids}}, projection={"role": 1}).to_list(length=None)
        for u in users:
            users_map[u["_id"]] = (u.get("role") or "").strip() or "guest"

    # 5) CSV 생성 (user_role, question, answer)
    sio = io.StringIO()
    writer = csv.writer(sio)
    writer.writerow(["user_role", "question", "answer"])

    for qa in grouped.values():
        q = qa.get("question", "") or ""
        a = qa.get("answer", "") or ""
        uid = qa.get("asker_user_id")

        r = "guest"
        oid = to_object_id(uid)
        if oid and oid in users_map:
            r = users_map[oid]

        writer.writerow([r, q, a])

    # 6) BOM 포함 UTF-8
    csv_bytes = sio.getvalue().encode("utf-8-sig")
    filename = f"{date}_question_data.csv"
    return filename, csv_bytes

# ---- Routes ----
# 기존 경로를 최대한 유지하면서 FastAPI 방식으로 응답
@fast_app.get("/api/v1/analytics/messages")
async def export_qa_csv(date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$")):
    """
    예: GET /export-qa-csv?date=2025-10-01
    """
    try:
        fname, content = await export_qa_csv_by_date(date)
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Failed to export QA CSV")
        raise HTTPException(status_code=500, detail=f"Error while exporting CSV: {e}")

    return Response(
        content=content,
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="{fname}"',
            "Cache-Control": "no-store",
        },
    )


def date_to_bson_datetime(d: date):
    return datetime(d.year, d.month, d.day, 15, 0, 0, 0, tzinfo=timezone.utc)

# ----- 유틸 -----
ALPHABET = string.ascii_lowercase + string.digits  # 소문자 + 숫자

def gen_code(length: int = 8) -> str:
    return ''.join(secrets.choice(ALPHABET) for _ in range(length))

# 기존 경로를 최대한 유지하면서 FastAPI 방식으로 응답
@fast_app.post("/api/v1/promotion")
async def create_promotion_codes(request: CreatePromotionCodeRequest):
    duplicate_check = await db.promotion_code_infos.find_one({"name": request.name}, projection={"_id": 1})

    if duplicate_check is not None:
        raise HTTPException(status_code=400, detail="Promotion with the same name already exists.")

    request.start_at = date_to_bson_datetime(request.start_at)
    request.end_at = date_to_bson_datetime(request.end_at)
    
    result = await db.promotion_code_infos.insert_one(request.dict())
    info_id = result.inserted_id

    await db.promotion_codes.create_index("code", unique=True)

    now_utc = datetime.now(timezone.utc)

    # 1차: 미존재 코드 미리 뽑아서 bulk insert 시도
    #  - in-batch 중복 제거(set)
    #  - DB 존재 여부 사전 체크(find_one)
    batch_codes = set()
    while len(batch_codes) < request.quantity:
        c = gen_code(8)
        if c in batch_codes:
            continue
        
        if await db.promotion_codes.find_one({"code": c}, projection={"_id": 1}) is None:
            batch_codes.add(c)

    docs = [
        {
            "code": c,                          # 평문 코드 저장
            "promotion_info": info_id,
            "created_at": now_utc
        }
        for c in batch_codes
    ]

    produced_codes = []
    need = request.quantity
    try:
        # 1차 bulk insert
        await db.promotion_codes.insert_many(docs, ordered=False)
        produced_codes.extend([d["code"] for d in docs])
    except BulkWriteError:
        # 일부 중복 발생 가능 → 아래에서 부족분 보강
        pass

    # 부족분 채우기(레이스 컨디션 포함 완전 보강)
    while len(produced_codes) < need:
        c = gen_code(8)
        try:
            await db.promotion_codes.insert_one({
                "code": c,
                "info": info_id,
                "created_at": now_utc,
            })
            produced_codes.append(c)
        except DuplicateKeyError:
            # 중복 → 다시 생성
            continue


def serialize_doc(value):
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, list):
        return [serialize_doc(item) for item in value]
    if isinstance(value, dict):
        return {key: serialize_doc(sub_value) for key, sub_value in value.items()}
    return value

@fast_app.get("/api/v1/promotion")
async def get_promotion_info(name: Optional[str] = Query(None)):
    search_options = {}

    if name:
        search_options["name"] = name

    return serialize_doc(await db.promotion_code_infos.find_one(search_options))


@fast_app.get("/api/v1/promotion/codes")
async def get_promotion_codes(id: str = Query(...)):
    promotion_info = await db.promotion_code_infos.find_one({"_id": ObjectId(id)})

    if not promotion_info:
        raise HTTPException(status_code=404, detail="Promotion info not found.")

    docs = serialize_doc(await db.promotion_codes.find({"promotion_info": ObjectId(id)}).to_list(length=None))

    # 컬럼: 모든 문서의 키 union (정렬은 선택)
    fieldnames = sorted({k for d in docs for k in d.keys()}) if docs else []

    # 값 직렬화(엑셀/CSV 친화적)
    def normalize(v: Any):
        if isinstance(v, ObjectId):
            return str(v)
        if isinstance(v, (datetime, date)):
            return v.isoformat()
        if isinstance(v, (list, dict)):
            # 구조화 데이터는 JSON 문자열로
            return json.dumps(v, ensure_ascii=False)
        return v


    # CSV 작성
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    for d in docs:
        writer.writerow({k: normalize(d.get(k)) for k in fieldnames})
    csv_text = buf.getvalue()

    filename = f"promotion_codes_{promotion_info['name']}.csv"
    # 파일 다운로드 응답
    return Response(
        content=csv_text,
        media_type="text/csv; charset=utf-8",
        headers={
            # RFC 5987: 한글 파일명 안전 처리
            "Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}"
        },
    )