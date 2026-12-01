import os
import sys
import threading
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import redis
from fastapi import FastAPI, Header, HTTPException, Response
from fastapi.responses import RedirectResponse
from kazoo.client import KazooClient
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, HttpUrl

BASE62 = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
OFFSET = 62**6  # every id from here encodes to exactly 7 chars
BLOCK = 1_000_000
CACHE_TTL = 24 * 3600
FREE_TTL = timedelta(days=90)

# 3 replicas x 2 workers x 10 = 60 conns, under postgres' default 100
db = ConnectionPool(
    os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/urls"),
    min_size=2,
    max_size=10,
    open=False,
)
cache = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379"), decode_responses=True)
zk = KazooClient(hosts=os.getenv("ZK_HOSTS", "localhost:2181"))

SCHEMA = """
create table if not exists users (
    id bigint primary key,
    is_premium boolean not null default false
);
create table if not exists urls (
    code text primary key,
    long_url text not null,
    user_id bigint,
    is_custom boolean not null default false,
    created_at timestamptz not null default now(),
    expires_at timestamptz
);
create index if not exists urls_expires_at on urls (expires_at);
"""


class IdBlock:
    """Takes 1M ids at a time from zookeeper, hands them out locally."""

    def __init__(self):
        self.lock = threading.Lock()
        self.next = self.end = 0

    def take(self):
        with self.lock:
            if self.next >= self.end:
                counter = zk.Counter("/url-shortener/counter")
                counter += BLOCK
                self.next, self.end = counter.pre_value, counter.post_value
            self.next += 1
            return self.next - 1


ids = IdBlock()


def base62(n):
    out = ""
    while n:
        n, r = divmod(n, 62)
        out = BASE62[r] + out
    return out


def is_premium(user_id):
    if user_id is None:
        return False
    with db.connection() as conn:
        row = conn.execute("select is_premium from users where id = %s", (user_id,)).fetchone()
    return bool(row and row[0])


def cleanup():
    db.open()
    with db.connection() as conn:
        deleted = conn.execute("delete from urls where expires_at < now()").rowcount
    print(f"deleted {deleted} expired urls")


@asynccontextmanager
async def lifespan(app):
    db.open()
    zk.start(timeout=30)
    with db.connection() as conn:
        conn.execute("select pg_advisory_xact_lock(1)")  # all workers boot at once, one creates tables
        conn.execute(SCHEMA)
    yield
    zk.stop()
    db.close()


app = FastAPI(lifespan=lifespan)


class NewUrl(BaseModel):
    long_url: HttpUrl
    custom_alias: str | None = None
    expires_at: datetime | None = None


@app.post("/v1/urls", status_code=201)
def create(body: NewUrl, x_user_id: int | None = Header(None)):
    now = datetime.now(UTC)
    expires_at = body.expires_at
    if expires_at and expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    if expires_at and expires_at <= now:
        raise HTTPException(400, "expires_at is in the past")
    if not is_premium(x_user_id):
        expires_at = min(expires_at or now + FREE_TTL, now + FREE_TTL)

    alias = body.custom_alias
    if alias and (len(alias) < 8 or any(c not in BASE62 for c in alias)):
        raise HTTPException(400, "custom_alias must be 8+ chars, letters and digits only")
    code = alias or base62(OFFSET + ids.take())

    with db.connection() as conn:
        row = conn.execute(
            """insert into urls (code, long_url, user_id, is_custom, expires_at)
               values (%s, %s, %s, %s, %s) on conflict do nothing returning code""",
            (code, str(body.long_url), x_user_id, bool(alias), expires_at),
        ).fetchone()
    if not row:
        raise HTTPException(409, "alias already taken")
    return {"code": code, "expires_at": expires_at}


@app.get("/v1/urls/{code}")
def details(code: str):
    with db.connection() as conn:
        row = conn.execute(
            "select code, long_url, user_id, is_custom, created_at, expires_at from urls where code = %s",
            (code,),
        ).fetchone()
    if not row:
        raise HTTPException(404)
    keys = ("code", "long_url", "user_id", "is_custom", "created_at", "expires_at")
    return dict(zip(keys, row))


@app.delete("/v1/urls/{code}", status_code=204)
def delete(code: str, x_user_id: int = Header()):
    with db.connection() as conn:
        row = conn.execute(
            "delete from urls where code = %s and user_id = %s returning code", (code, x_user_id)
        ).fetchone()
    if not row:
        raise HTTPException(404)
    cache.delete(code)
    return Response(status_code=204)


@app.get("/{code}")
def redirect(code: str):
    long_url = cache.get(code)
    if long_url:
        return RedirectResponse(long_url, status_code=302)

    with db.connection() as conn:
        row = conn.execute("select long_url, expires_at from urls where code = %s", (code,)).fetchone()
    if not row:
        raise HTTPException(404)

    long_url, expires_at = row
    now = datetime.now(UTC)
    if expires_at and expires_at <= now:
        raise HTTPException(410, "link expired")

    ttl = CACHE_TTL
    if expires_at:
        ttl = min(ttl, int((expires_at - now).total_seconds()))
    cache.set(code, long_url, ex=max(ttl, 1))
    return RedirectResponse(long_url, status_code=302)


if __name__ == "__main__" and sys.argv[1:] == ["cleanup"]:
    cleanup()
