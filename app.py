"""
Архиватор заявлений — демо-сервис для курсовой работы.
Асинхронная архивация (202 + фоновый воркер), синхронное восстановление,
идемпотентность на уровне БД, журнал аудита, TTL-очистка.
"""
import hashlib
import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel, Field

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://archive:archive@db:5432/archive"
)
STORAGE_DIR = Path(os.environ.get("STORAGE_DIR", "storage"))

app = FastAPI(
    title="Архиватор заявлений (демо)",
    version="1.0.0",
    description="Асинхронный приём заявлений на архивацию, синхронное восстановление, политики TTL.",
)


# ---------- модели ----------
class ArchiveRequest(BaseModel):
    source_service_id: int
    application_type_id: int
    application_id: str = Field(max_length=128)
    idempotency_key: str = Field(max_length=255)
    ttl_months: Optional[int] = Field(default=None, ge=0)
    data: dict[str, Any]


class PolicyRequest(BaseModel):
    source_service_id: int
    application_type_id: int
    ttl_months: int = Field(ge=1)


# ---------- утилиты ----------
def get_conn():
    return psycopg2.connect(DATABASE_URL, cursor_factory=psycopg2.extras.RealDictCursor)


def log_action(conn, app_id: int, action: str, actor: str, details: dict | None = None):
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO archive_log (archived_application_id, action, actor, details) "
            "VALUES (%s, %s, %s, %s)",
            (app_id, action, actor, psycopg2.extras.Json(details or {})),
        )


# ---------- запуск ----------
@app.on_event("startup")
def startup():
    # ждём готовности базы (композиция поднимает сервисы параллельно)
    for _ in range(30):
        try:
            get_conn().close()
            break
        except Exception:
            time.sleep(1)
    else:
        raise RuntimeError("База данных недоступна")
    STORAGE_DIR.mkdir(parents=True, exist_ok=True)
    threading.Thread(target=worker_loop, daemon=True).start()
    print("[startup] воркер запущен, хранилище:", STORAGE_DIR)


# ---------- фоновый воркер (аналог очереди в прототипе) ----------
def worker_loop():
    while True:
        try:
            process_pending()
        except Exception as e:  # noqa: BLE001
            print(f"[worker] ошибка: {e}")
        time.sleep(2)


def process_pending():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id, payload FROM archived_application WHERE status = 'RECEIVED' ORDER BY id"
        )
        rows = cur.fetchall()
    for row in rows:
        raw = json.dumps(row["payload"], ensure_ascii=False, sort_keys=True).encode("utf-8")
        path = STORAGE_DIR / f"{row['id']}.json"
        path.write_bytes(raw)
        checksum = hashlib.sha256(raw).hexdigest()
        with get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE archived_application SET status = 'STORED', storage_path = %s, "
                "checksum = %s, updated_at = now() "
                "WHERE id = %s AND status = 'RECEIVED'",
                (str(path), checksum, row["id"]),
            )
            if cur.rowcount:
                log_action(conn, row["id"], "STORED", "worker", {"path": str(path)})
            conn.commit()
        print(f"[worker] заявление #{row['id']} -> STORED")


# ---------- API ----------
@app.post("/api/v1/archive", status_code=202)
def archive(req: ArchiveRequest, response: Response):
    """Асинхронный приём заявления. Дубль по idempotency_key -> 200 без повторной работы."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT ttl_months FROM archive_policy "
            "WHERE source_service_id = %s AND application_type_id = %s",
            (req.source_service_id, req.application_type_id),
        )
        pol = cur.fetchone()
        if pol is None:
            raise HTTPException(
                400, "Для этой пары (источник, тип заявления) не задана политика хранения"
            )
        ttl = req.ttl_months if req.ttl_months is not None else pol["ttl_months"]

        cur.execute(
            """
            INSERT INTO archived_application
                (source_service_id, application_type_id, application_id,
                 idempotency_key, status, payload, expires_at)
            VALUES (%s, %s, %s, %s, 'RECEIVED', %s, now() + make_interval(months => %s))
            ON CONFLICT (source_service_id, idempotency_key) DO NOTHING
            RETURNING id, application_id, status, expires_at
            """,
            (
                req.source_service_id,
                req.application_type_id,
                req.application_id,
                req.idempotency_key,
                psycopg2.extras.Json(req.data),
                ttl,
            ),
        )
        row = cur.fetchone()

        if row is None:  # дубль: запись уже есть
            cur.execute(
                "SELECT id, status, expires_at FROM archived_application "
                "WHERE source_service_id = %s AND idempotency_key = %s",
                (req.source_service_id, req.idempotency_key),
            )
            row = cur.fetchone()
            conn.commit()
            response.status_code = 200
            return {
                "archive_id": row["id"],
                "status": row["status"],
                "expires_at": row["expires_at"],
                "idempotent_replay": True,
            }

        log_action(conn, row["id"], "RECEIVED", "api",
                   {"application_id": req.application_id, "ttl_months": ttl})
        conn.commit()

    return {
        "archive_id": row["id"],
        "status": row["status"],
        "expires_at": row["expires_at"],
        "idempotent_replay": False,
    }


@app.get("/api/v1/archive/restore")
def restore(source_service_id: int, application_id: str):
    """Синхронное восстановление: 200 / 404 / 409 (истёк TTL)."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT * FROM archived_application "
            "WHERE source_service_id = %s AND application_id = %s "
            "ORDER BY id DESC LIMIT 1",
            (source_service_id, application_id),
        )
        row = cur.fetchone()
        if row is None:
            raise HTTPException(404, "Заявление не найдено в архиве")
        if row["status"] == "DELETED":
            raise HTTPException(409, "Заявление удалено по политике хранения (истёк TTL)")

        raw = Path(row["storage_path"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != row["checksum"]:
            raise HTTPException(500, "Контрольная сумма не совпала — файл повреждён")

        log_action(conn, row["id"], "RESTORED", "support",
                   {"application_id": application_id})
        conn.commit()

    return {
        "source_service_id": row["source_service_id"],
        "application_type_id": row["application_type_id"],
        "application_id": row["application_id"],
        "archived_at": row["updated_at"],
        "data": json.loads(raw.decode("utf-8")),
        "audit": "восстановление зафиксировано в archive_log",
    }


@app.get("/api/v1/policies")
def list_policies():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT p.id, s.code AS source, t.code AS app_type, p.ttl_months "
            "FROM archive_policy p "
            "JOIN source_service s ON s.id = p.source_service_id "
            "JOIN application_type t ON t.id = p.application_type_id "
            "ORDER BY p.id"
        )
        return cur.fetchall()


@app.post("/api/v1/policies", status_code=201)
def upsert_policy(p: PolicyRequest):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO archive_policy (source_service_id, application_type_id, ttl_months) "
            "VALUES (%s, %s, %s) "
            "ON CONFLICT (source_service_id, application_type_id) "
            "DO UPDATE SET ttl_months = EXCLUDED.ttl_months",
            (p.source_service_id, p.application_type_id, p.ttl_months),
        )
        conn.commit()
    return {"status": "ok", "ttl_months": p.ttl_months}


@app.post("/api/v1/jobs/cleanup")
def cleanup():
    """Батчевая очистка по TTL: до 10 000 записей за запуск (SLA демо)."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id, storage_path FROM archived_application "
            "WHERE status = 'STORED' AND expires_at < now() LIMIT 10000"
        )
        rows = cur.fetchall()
        for r in rows:
            if r["storage_path"] and Path(r["storage_path"]).exists():
                Path(r["storage_path"]).unlink()
            cur.execute(
                "UPDATE archived_application SET status = 'DELETED', storage_path = NULL, "
                "updated_at = now() WHERE id = %s",
                (r["id"],),
            )
            log_action(conn, r["id"], "DELETED", "ttl-job", {})
        conn.commit()
    return {"deleted": len(rows)}


@app.get("/health")
def health():
    get_conn().close()
    return {"status": "ok"}
