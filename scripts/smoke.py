"""Read-only deployment checks. Set BASE_URL to check a running service."""

import os

import httpx
from dotenv import load_dotenv

HOOKS = {
    "/api/eval/actors": "post",
    "/api/orders": "post",
    "/api/orders/{id}": "get",
    "/api/orders/{id}/status": "post",
    "/api/orders/{id}/track": "get",
    "/api/riders/{id}/location": "post",
    "/api/riders/{id}/offers": "get",
    "/api/riders/{id}/offers/{offerId}/accept": "post",
    "/api/payments/webhook": "post",
    "/api/support/ask": "post",
    "/api/admin/delays": "get",
    "/api/admin/dispatch": "get",
    "/api/orders/{id}/refund": "post",
    "/api/riders/{id}/batch-pickup": "post",
}


def main():
    load_dotenv()
    url = os.getenv("BASE_URL", "http://127.0.0.1:8000")
    with httpx.Client(base_url=url, timeout=120, trust_env=False) as client:
        health = client.get("/health").raise_for_status().json()
        if health["status"] != "ok" or "tracking" not in health["tasks"]:
            raise RuntimeError("Unhealthy API or tracking listener")
        paths = client.get("/openapi.json").raise_for_status().json()["paths"]
        for path, method in HOOKS.items():
            if method not in paths.get(path, {}):
                raise RuntimeError(f"Missing {method.upper()} {path}")
        for path in ("/docs", "/track/", "/track/track.js", "/track/track.css"):
            client.get(path).raise_for_status()
        if client.get("/api/admin/dispatch").status_code != 401:
            raise RuntimeError("Expected admin authentication challenge")
        print("API, documentation, tracker and admin access checks passed.", health["tasks"])


if __name__ == "__main__":
    main()
