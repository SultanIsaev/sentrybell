#!/usr/bin/env python3
"""Verify the UI, API, and durable tick-to-alert path without a provider key."""

import argparse
import json
from datetime import datetime, timedelta, timezone
from urllib.request import Request, urlopen
from uuid import uuid4


def run(url):
    def request(method, path, payload=None):
        data = json.dumps(payload).encode() if payload is not None else None
        req = Request(url + path, data=data, method=method, headers={"Content-Type": "application/json"})
        with urlopen(req, timeout=10) as response:
            body = response.read()
            if response.headers.get_content_type() == "application/json":
                return json.loads(body)
            return body

    assert request("GET", "/healthz")["ready"], "SentryBell is not ready"
    assert b"SentryBell" in request("GET", "/ui/"), "The workspace page did not load"

    tag = uuid4().hex[:12]
    symbol = "EVAL:SMOKE-" + tag.upper()
    user_path = "/users/smoke-" + tag
    result = request("POST", user_path + "/rules", {
        "name": "Local crossing",
        "symbols": [symbol],
        "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 100}},
    })
    rule_id = result["rule_id"]
    try:
        now = datetime.now(timezone.utc)
        timestamps = [(now + timedelta(milliseconds=i)).isoformat() for i in range(3)]
        ticks = [
            {"symbol": symbol, "price": price, "timestamp": timestamp}
            for price, timestamp in zip([99, 101, 102], timestamps)
        ]
        assert request("POST", "/eval/ticks", {"ticks": ticks})["accepted"] == 3
        alerts = request("GET", user_path + "/alerts")["alerts"]
        assert len(alerts) == 1, alerts
        alert = alerts[0]
        assert (alert["rule_id"], alert["symbol"], alert["values"]["price"]) == (rule_id, symbol, 101)
        triggered = datetime.fromisoformat(alert["triggered_at"].replace("Z", "+00:00"))
        assert triggered == now + timedelta(milliseconds=1), alert
    finally:
        request("DELETE", user_path + "/rules/" + rule_id)
    print("Health, UI, and durable price crossing passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    run(parser.parse_args().url.rstrip("/"))
