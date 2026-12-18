"""Integration smoke test. Run after docker compose up --build -d."""
import json
import os
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

BASE = os.getenv("SMOKE_BASE", "http://127.0.0.1:8081").rstrip("/")
ANALYTICS = os.getenv("SMOKE_ANALYTICS", "http://127.0.0.1:8010").rstrip("/")
WEB = os.getenv("SMOKE_WEB", "http://127.0.0.1:3000").rstrip("/")


def request(path, *, base=BASE, user=None, body=None, key=None):
    headers = {}
    if user is not None:
        headers["X-User-Id"] = str(user)
    if key is not None:
        headers["Idempotency-Key"] = key
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    try:
        with urlopen(Request(base + path, data=data, headers=headers), timeout=8) as r:
            code, data, content_type = r.status, r.read(), r.headers.get("Content-Type", "")
    except HTTPError as r:
        code, data, content_type = r.code, r.read(), r.headers.get("Content-Type", "")
    return code, json.loads(data) if "application/json" in content_type else data.decode()


def until(check, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(2)
    raise AssertionError(f"timeout waiting for {check.__name__}")


def main():
    until(lambda: request("/health")[0] == 200)
    for base in (BASE, WEB):
        status, html = request("/", base=base)
        assert status == 200 and "<html" in html.lower() and "userSelect" in html
    status, users = request("/users.json")
    assert status == 200 and isinstance(users, dict) and len(users) >= 2
    assert request("/users.json", base=WEB) == (200, users)
    assert request("/", base=ANALYTICS) == (200, {"status": "ok"})
    status, stand = request("/v1/stand/status")
    assert status == 200 and set(stand["nodes"]) == {"shard1", "shard2"}
    assert len(stand["shards"]) == 2 and all(s.get("available") for s in stand["shards"])
    assert request("/v1/folders/inbox")[0] == 401
    # Login in this demo is selecting an ID (X-User-Id), not password auth.
    from hashlib import md5
    from bisect import bisect_right
    points = sorted((int(md5(f"{name}#{i}".encode()).hexdigest(), 16), name)
                    for name in stand["nodes"] for i in range(64))
    hashes = [p[0] for p in points]
    def shard(user):
        return points[bisect_right(hashes, int(md5(str(user).encode()).hexdigest(), 16)) % len(points)][1]
    sender = next(iter(users))
    recipient = next((uid for uid in users if shard(uid) != shard(sender)), None)
    assert recipient is not None, "need users on different shards for smoke test"
    assert request("/v1/folders/inbox", user=sender)[0] == 200
    key = str(uuid.uuid4())
    payload = {"to": users[recipient], "subject": "smoke-" + key, "body": "Compose smoke test"}
    code, sent = request("/v1/messages", user=sender, key=key, body=payload)
    assert code in (200, 202), (code, sent)
    assert sent.get("message_id"), sent
    mid = sent["message_id"]
    code, duplicate = request("/v1/messages", user=sender, key=key, body=payload)
    assert code == 200 and duplicate["message_id"] == mid
    def delivered():
        code, inbox = request("/v1/folders/inbox", user=recipient)
        if code != 200:
            return None
        return next((m for m in inbox["messages"] if m["message_id"] == mid), None)
    entry = until(delivered)
    code, opened = request(f"/v1/messages/{entry['id']}", user=recipient)
    assert code == 200 and opened["body"] == payload["body"]
    def analytics_ready():
        code, history = request("/v1/delivery-history", user=sender)
        if code != 200:
            return False
        return any(i["message_id"] == mid and {"accepted", "delivered"} <=
                   {s["code"] for s in i["statuses"]} for i in history["items"])
    until(analytics_ready)
    print("OK: HTML, users.json, health, login, stand/status, cross-shard send, dedup, read, analytics")


if __name__ == "__main__":
    main()
