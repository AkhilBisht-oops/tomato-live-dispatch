"""JWTs identify an actor. Always check ownership in addition to role."""

import hmac
import os
import time
from dataclasses import dataclass
from typing import Annotated
from uuid import UUID

import jwt
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from .db import enabled, many
from .models import ActorGroup, Actors

router = APIRouter()
bearer = HTTPBearer(auto_error=False)


@dataclass(frozen=True)
class Principal:
    id: UUID
    role: str
    expires_at: int | None = None

    def require(self, role, owner=None):
        if self.role != role or (owner is not None and self.id != owner):
            raise HTTPException(403, "Permission denied")


def token(actor_id, role):
    now = int(time.time())
    return jwt.encode(
        {"iss": "tomato", "sub": str(actor_id), "role": role, "iat": now, "exp": now + 86400},
        os.environ["JWT_SECRET"],
        algorithm="HS256",
    )


async def authenticate(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
):
    if credentials:
        # Retain only verified claims and a digest, never the bearer string. Each
        # process has a bounded cache scoped to the application lifespan.
        secret = os.environ["JWT_SECRET"]
        cache = request.app.state.verified_tokens
        key = hmac.digest(secret.encode(), credentials.credentials.encode(), "sha256")
        cached = cache.get(key)
        if cached:
            if time.time() >= cached.expires_at:
                del cache[key]
                raise HTTPException(
                    401,
                    "Missing, expired or invalid bearer token",
                    headers={"WWW-Authenticate": "Bearer"},
                )
            cache.move_to_end(key)
            return cached
        try:
            data = jwt.decode(
                credentials.credentials,
                secret,
                algorithms=["HS256"],
                issuer="tomato",
                options={"require": ["sub", "role", "iat", "exp"]},
            )
            if data["role"] in ("customer", "restaurant", "rider", "admin"):
                user = Principal(UUID(data["sub"]), data["role"], int(data["exp"]))
                cache[key] = user
                if len(cache) > 1024:
                    cache.popitem(last=False)
                return user
        except (jwt.InvalidTokenError, ValueError, TypeError):
            pass
    raise HTTPException(
        401, "Missing, expired or invalid bearer token", headers={"WWW-Authenticate": "Bearer"}
    )


User = Annotated[Principal, Depends(authenticate)]


@router.post("/api/eval/actors", tags=["Evaluation"], response_model=ActorGroup)
async def actors(body: Actors, request: Request):
    """Create synthetic actors at a common origin. Riders must ping to go online."""
    if not enabled("ENABLE_EVAL"):
        raise HTTPException(404, "Evaluation disabled")
    result = {}
    async with request.app.state.pool.connection() as conn:
        for role in ("rider", "restaurant", "customer"):
            rows = await many(
                conn,
                """
                INSERT INTO actors(role,home)
                SELECT %s, ST_SetSRID(ST_MakePoint(%s,%s),4326)::geography
                FROM generate_series(1,%s::int) RETURNING id
                """,
                (role, body.near.lng, body.near.lat, getattr(body, role + "s")),
            )
            group = [{"id": r["id"], "token": token(r["id"], role)} for r in rows]
            if role == "rider" and rows:
                await conn.execute(
                    """
                    INSERT INTO rider_slots(rider_id,slot)
                    SELECT id, slot FROM unnest(%s::uuid[]) AS id
                    CROSS JOIN generate_series(1,%s::int) AS slot
                    """,
                    ([r["id"] for r in rows], body.rider_capacity),
                )
                for entry in group:
                    entry["capacity"] = body.rider_capacity
            result[role + "s"] = group
    return result
