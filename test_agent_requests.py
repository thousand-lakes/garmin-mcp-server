"""End-to-end tests imitating AI agent questions against a deployed Garmin MCP server."""

import datetime
import json
import os
import subprocess
import sys
import time
import urllib.request

MCP_URL = os.environ.get("GARMIN_MCP_URL", "").strip()
if not MCP_URL:
    raise SystemExit("Set GARMIN_MCP_URL (e.g. https://<your-service>/mcp) before running tests.")


def get_auth_token() -> str:
    if token := os.environ.get("MCP_AUTH_TOKEN"):
        return token.strip()
    return subprocess.check_output(
        ["gcloud", "secrets", "versions", "access", "latest", "--secret=garmin_mcp"],
        text=True,
    ).strip()


def post_mcp(url: str, token: str, payload: dict, session_id: str | None = None) -> tuple[int, str | None, dict]:
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if session_id:
        headers["mcp-session-id"] = session_id

    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read().decode("utf-8")
        sid = resp.headers.get("mcp-session-id")
        for line in raw.splitlines():
            if line.startswith("data: "):
                return resp.status, sid, json.loads(line[len("data: "):])
        return resp.status, sid, json.loads(raw) if raw.strip() else {}


def main() -> int:
    token = get_auth_token()
    today = datetime.date.today()
    yesterday = (today - datetime.timedelta(days=1)).isoformat()
    week_ago = (today - datetime.timedelta(days=7)).isoformat()

    # 1. Initialize MCP session
    status, sid, init_res = post_mcp(
        MCP_URL,
        token,
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "ai-agent-sim", "version": "1.0"},
            },
        },
    )
    assert status == 200 and sid, f"Initialize failed: {status}, {init_res}"
    print(f"[PASS] initialize (session={sid[:8]}...)")

    # Send initialized notification
    req = urllib.request.Request(
        MCP_URL,
        data=json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "mcp-session-id": sid,
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15):
        pass

    # 2. List tools and verify all 19 tools + ToolAnnotations
    _, _, tools_res = post_mcp(
        MCP_URL,
        token,
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
        sid,
    )
    tools = tools_res["result"]["tools"]
    expected_tools = {
        "search_activities",
        "get_activity_details",
        "download_activity_file",
        "get_activity_summary_range",
        "get_activity_types",
        "get_sleep",
        "get_hrv",
        "get_body_battery",
        "get_stress",
        "get_heart_rate",
        "get_spo2",
        "get_fitness_metrics",
        "get_weight",
        "get_daily_summary",
        "get_steps_and_hydration",
        "get_nutrition_logs",
        "get_user_profile",
        "get_menstrual_cycle",
        "get_period_summary",
    }
    found_names = {t["name"] for t in tools}
    assert found_names == expected_tools, f"Tool mismatch: missing={expected_tools - found_names}, extra={found_names - expected_tools}"
    for t in tools:
        ann = t.get("annotations") or {}
        assert ann.get("readOnlyHint") is True, f"{t['name']} missing readOnlyHint=True: {ann}"
        assert ann.get("destructiveHint") is False, f"{t['name']} missing destructiveHint=False: {ann}"
        assert ann.get("idempotentHint") is True, f"{t['name']} missing idempotentHint=True: {ann}"
        assert ann.get("openWorldHint") is True, f"{t['name']} missing openWorldHint=True: {ann}"
    print(f"[PASS] tools/list ({len(tools)} tools, all read-only annotations verified)")

    # 3. Fetch latest activity ID dynamically
    _, _, act_res = post_mcp(
        MCP_URL,
        token,
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "search_activities", "arguments": {"limit": 1}},
        },
        sid,
    )
    act_content = act_res.get("result", {}).get("content", [])
    latest_id = None
    if act_content:
        latest_id = str(json.loads(act_content[0]["text"]).get("activityId"))
    print(f"[PASS] search_activities(limit=1) -> activityId={latest_id}")

    # 4. Run AI-agent scenarios covering all remaining tools
    agent_calls: list[tuple[str, dict]] = [
        ("get_activity_summary_range", {"from_date": week_ago, "until_date": today.isoformat()}),
        ("get_activity_types", {}),
        ("get_body_battery", {"start_date": yesterday, "end_date": yesterday, "summary": True}),
        ("get_stress", {"start_date": yesterday, "end_date": yesterday}),
        ("get_sleep", {"calendar_date": yesterday, "summary": True}),
        ("get_hrv", {"calendar_date": yesterday}),
        ("get_heart_rate", {"calendar_date": yesterday}),
        ("get_spo2", {"calendar_date": yesterday}),
        ("get_fitness_metrics", {"start_date": week_ago, "end_date": today.isoformat(), "calendar_date": yesterday}),
        ("get_weight", {"start_date": week_ago, "end_date": today.isoformat()}),
        ("get_daily_summary", {"calendar_date": yesterday}),
        ("get_steps_and_hydration", {"start_date": week_ago, "end_date": today.isoformat()}),
        ("get_nutrition_logs", {"date": yesterday}),
        ("get_user_profile", {}),
        ("get_menstrual_cycle", {"calendar_date": yesterday}),
        ("get_period_summary", {"start_date": week_ago, "end_date": today.isoformat()}),
    ]
    if latest_id:
        agent_calls.insert(0, ("get_activity_details", {"activity_id": latest_id, "summary": True}))
        agent_calls.insert(1, ("download_activity_file", {"activity_id": latest_id}))

    failures = 0
    for idx, (tool_name, args) in enumerate(agent_calls, start=4):
        t0 = time.monotonic()
        _, _, res = post_mcp(
            MCP_URL,
            token,
            {
                "jsonrpc": "2.0",
                "id": idx,
                "method": "tools/call",
                "params": {"name": tool_name, "arguments": args},
            },
            sid,
        )
        elapsed_ms = (time.monotonic() - t0) * 1000
        result = res.get("result", {})
        is_error = result.get("isError", False)
        content = result.get("content", [])
        raw_text = content[0].get("text", "") if content else ""
        size_bytes = len(raw_text.encode("utf-8"))
        preview = raw_text[:120].replace("\n", " ")

        if is_error:
            failures += 1
            print(f"[FAIL] {tool_name}({args}) -> {preview}")
        elif args.get("summary") is True or tool_name == "get_heart_rate":
            if size_bytes >= 6144:
                failures += 1
                print(f"[FAIL] {tool_name} payload too large: {size_bytes} bytes (>= 6144)")
            else:
                print(f"[PASS] {tool_name}({args}) [{size_bytes}B, {elapsed_ms:.0f}ms] -> {preview}...")
        else:
            print(f"[PASS] {tool_name}({args}) [{size_bytes}B, {elapsed_ms:.0f}ms] -> {preview}...")

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
