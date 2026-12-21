import hmac
import json
import os
import time
from uuid import uuid4

from dotenv import load_dotenv

load_dotenv()


def auth(actor):
    return {"Authorization": "Bearer " + actor["token"]}


def payment(order, event_id=None, *, amount=None, timestamp=None):
    """Preserve the exact bytes. Whitespace changes the MAC."""
    event = {
        "id": event_id or str(uuid4()),
        "type": "payment.succeeded",
        "data": {"order_id": order["id"], "amount": order["total"] if amount is None else amount},
    }
    raw = json.dumps(event).encode()
    ts = str(timestamp if timestamp is not None else int(time.time()))
    signature = hmac.digest(
        os.environ["WEBHOOK_SECRET"].encode(), ts.encode() + b"." + raw, "sha256"
    ).hex()
    return {
        "content": raw,
        "headers": {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={signature}"},
    }
