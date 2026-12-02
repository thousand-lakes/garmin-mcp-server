import asyncio
from collections import OrderedDict, deque
import contextlib
from datetime import datetime, timezone
import hmac
import os
import time
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse
from starlette.routing import Mount

GARMIN_BASE_URL = "https://personal.connectapi.garmin.com"
TOKEN_ENDPOINT = "/personalapitoken-service/personal-api/personal-api-key/token"

GARMIN_API_KEY = os.environ["GARMIN_API_KEY"].strip()
MCP_AUTH_TOKEN = os.environ["MCP_AUTH_TOKEN"].strip()

mcp = FastMCP(
    "Garmin Connect Personal",
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)

READ_ONLY_ANNOTATIONS = ToolAnnotations(
    readOnlyHint=True,
    destructiveHint=False,
    idempotentHint=True,
    openWorldHint=True,
)


class GarminTokenManager:
    """Exchanges a Personal API Key for an OAuth2 access_token and caches it in memory."""

    def __init__(self) -> None:
        self._access_token: str | None = None
        self._expires_at: float = 0.0
        self._lock = asyncio.Lock()

    async def get_token(self, client: httpx.AsyncClient, force_refresh: bool = False) -> str:
        async with self._lock:
            if not force_refresh and self._access_token and time.time() < (self._expires_at - 60):
                return self._access_token

            resp = await client.post(
                TOKEN_ENDPOINT,
                headers={
                    "Authorization": f"ApiKey {GARMIN_API_KEY}",
                    "Accept": "*/*",
                },
            )
            resp.raise_for_status()
            text = resp.text.strip()
            if text.startswith("{"):
                data = resp.json()
                token = data.get("access_token") or data.get("token")
                if not token:
                    raise RuntimeError(f"Failed to extract access_token from Garmin response: {list(data.keys())}")
                expires_in = int(data.get("expires_in", 3600))
            else:
                token = text
                if not token:
                    raise RuntimeError("Empty response from Garmin token endpoint")
                expires_in = 3600

            self._access_token = token
            self._expires_at = time.time() + expires_in
            return self._access_token


token_manager = GarminTokenManager()
_http_client: httpx.AsyncClient | None = None
_garmin_semaphore = asyncio.Semaphore(4)

CACHE_MAX_SIZE = 500
CACHE_TTL_TODAY_SECONDS = 300
CACHE_TTL_HISTORICAL_SECONDS = 3600
_response_cache: OrderedDict[tuple[str, tuple[tuple[str, str], ...]], tuple[float, Any]] = OrderedDict()


async def _get_client() -> httpx.AsyncClient:
    if _http_client is not None:
        return _http_client
    return httpx.AsyncClient(base_url=GARMIN_BASE_URL, timeout=25.0)


def _cache_ttl_for(path: str, params: dict[str, Any]) -> int:
    today_utc = datetime.now(timezone.utc).date().isoformat()
    if today_utc in path or any(today_utc in str(v) for v in params.values()):
        return CACHE_TTL_TODAY_SECONDS
    return CACHE_TTL_HISTORICAL_SECONDS


def _get_cached(key: tuple[str, tuple[tuple[str, str], ...]]) -> Any | None:
    entry = _response_cache.get(key)
    if entry is None:
        return None
    expires_at, data = entry
    if time.monotonic() >= expires_at:
        _response_cache.pop(key, None)
        return None
    _response_cache.move_to_end(key)
    return data


def _set_cached(key: tuple[str, tuple[tuple[str, str], ...]], data: Any, ttl: int) -> None:
    _response_cache[key] = (time.monotonic() + ttl, data)
    _response_cache.move_to_end(key)
    while len(_response_cache) > CACHE_MAX_SIZE:
        _response_cache.popitem(last=False)


async def garmin_get(path: str, params: dict[str, Any] | None = None, accept: str = "application/json") -> Any:
    """Shared HTTP client for Garmin Personal API with TTL cache, concurrency cap, and retries."""
    clean_params = {k: v for k, v in (params or {}).items() if v is not None}
    cache_key = (path, tuple(sorted((k, str(v)) for k, v in clean_params.items())))

    cached = _get_cached(cache_key)
    if cached is not None:
        return cached

    client = await _get_client()
    close_after = client is not _http_client

    try:
        async with _garmin_semaphore:
            resp: httpx.Response | None = None
            for attempt in range(3):
                token = await token_manager.get_token(client)
                headers = {
                    "Authorization": f"Bearer {token}",
                    "Accept": accept,
                }
                resp = await client.get(path, headers=headers, params=clean_params)

                if resp.status_code == 401:
                    token = await token_manager.get_token(client, force_refresh=True)
                    headers["Authorization"] = f"Bearer {token}"
                    resp = await client.get(path, headers=headers, params=clean_params)

                if resp.status_code in (429, 502, 503) and attempt < 2:
                    retry_after = resp.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after and retry_after.isdigit() else float(2**attempt)
                    await asyncio.sleep(delay)
                    continue
                break

            assert resp is not None
            if resp.status_code == 404:
                return {"status": "no_data", "path": path}

            resp.raise_for_status()
            if not resp.content:
                return {"status": "no_data", "path": path}
            if "application/json" in resp.headers.get("content-type", ""):
                data = resp.json()
                _set_cached(cache_key, data, _cache_ttl_for(path, clean_params))
                return data
            return {
                "status": "binary_or_text_response",
                "content_type": resp.headers.get("content-type"),
                "bytes_length": len(resp.content),
            }
    finally:
        if close_after:
            await client.aclose()


def _summarize_sleep_entry(entry: dict[str, Any]) -> dict[str, Any]:
    return {
        "calendarDate": entry.get("calendarDate"),
        "sleepTimeSeconds": entry.get("sleepTimeSeconds"),
        "napTimeSeconds": entry.get("napTimeSeconds"),
        "deepSleepSeconds": entry.get("deepSleepSeconds"),
        "lightSleepSeconds": entry.get("lightSleepSeconds"),
        "remSleepSeconds": entry.get("remSleepSeconds"),
        "awakeSleepSeconds": entry.get("awakeSleepSeconds"),
        "sleepScores": entry.get("sleepScores"),
        "avgOvernightHrv": entry.get("avgOvernightHrv"),
        "restingHeartRate": entry.get("restingHeartRate"),
    }


def _summarize_body_battery_entry(entry: dict[str, Any]) -> dict[str, Any]:
    values = [pair[1] for pair in entry.get("bodyBatteryValuesArray", []) if len(pair) >= 2 and pair[1] is not None]
    return {
        "date": entry.get("date"),
        "charged": entry.get("charged"),
        "drained": entry.get("drained"),
        "minLevel": min(values) if values else None,
        "maxLevel": max(values) if values else None,
        "feedback": entry.get("bodyBatteryDynamicFeedbackEvent"),
    }


# =====================================================================
# 1. ACTIVITIES
# =====================================================================

@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def search_activities(
    start: int = 0,
    limit: int = 20,
    activity_type: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> Any:
    """Search Garmin activities. Dates must be in YYYY-MM-DD format."""
    return await garmin_get(
        "/activitylist-service/activities/search/activities",
        {
            "start": start,
            "limit": limit,
            "activityType": activity_type,
            "startDate": start_date,
            "endDate": end_date,
        },
    )


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_activity_details(
    activity_id: str,
    include_workouts: bool = False,
    summary: bool = True,
) -> Any:
    """Get details for a specific activity by ID. Set summary=False for full raw payload."""
    data = await garmin_get(f"/activity-service/activity/{activity_id}")
    if summary and isinstance(data, dict) and "summaryDTO" in data:
        s = data["summaryDTO"]
        result: dict[str, Any] = {
            "activityId": data.get("activityId"),
            "activityName": data.get("activityName"),
            "activityType": data.get("activityTypeDTO", {}).get("typeKey"),
            "startTimeLocal": s.get("startTimeLocal"),
            "duration": s.get("duration"),
            "movingDuration": s.get("movingDuration"),
            "distance": s.get("distance"),
            "elevationGain": s.get("elevationGain"),
            "averageSpeed": s.get("averageSpeed"),
            "averageHR": s.get("averageHR"),
            "maxHR": s.get("maxHR"),
            "calories": s.get("calories"),
            "trainingEffect": s.get("trainingEffect"),
            "anaerobicTrainingEffect": s.get("anaerobicTrainingEffect"),
        }
    else:
        result = data
    if include_workouts and isinstance(result, dict):
        result["workouts"] = await garmin_get(f"/activity-service/activity/{activity_id}/workouts")
    return result


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def download_activity_file(activity_id: str) -> Any:
    """Download the original activity file (FIT/TCX/GPX) and return its metadata and byte size."""
    return await garmin_get(f"/download-service/files/activity/{activity_id}", accept="*/*")


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_activity_summary_range(from_date: str, until_date: str) -> Any:
    """Get activity summary statistics for a date range (YYYY-MM-DD)."""
    return await garmin_get(f"/wellnessactivity-service/activity/summary/range/{from_date}/{until_date}")


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_activity_types() -> Any:
    """List all supported activity types in Garmin Connect."""
    return await garmin_get("/activity-service/activity/activityTypes/simple")


# =====================================================================
# 2. SLEEP
# =====================================================================

@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_sleep(
    calendar_date: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    summary: bool = True,
) -> Any:
    """Get sleep data for a single calendar_date (YYYY-MM-DD) or a start_date/end_date range. Set summary=False for raw payload."""
    if start_date and end_date:
        data = await garmin_get(
            "/sleep-service/sleep/dailySleepSummariesByDate",
            {"startDate": start_date, "endDate": end_date},
        )
        if summary and isinstance(data, list):
            return [_summarize_sleep_entry(d) for d in data if isinstance(d, dict)]
        return data
    data = await garmin_get("/sleep-service/sleep/dailySleep", {"date": calendar_date})
    if summary and isinstance(data, dict) and "sleepTimeSeconds" in data:
        return _summarize_sleep_entry(data)
    return data


# =====================================================================
# 3. HRV, BODY BATTERY, STRESS
# =====================================================================

@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_hrv(
    calendar_date: str | None = None,
    from_date: str | None = None,
    to_date: str | None = None,
) -> Any:
    """Get Heart Rate Variability (HRV) for a calendar_date or a from_date/to_date range (YYYY-MM-DD)."""
    if from_date and to_date:
        return await garmin_get(f"/hrv-service/hrv/daily/{from_date}/{to_date}")
    return await garmin_get(f"/hrv-service/hrv/{calendar_date}")


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_body_battery(start_date: str, end_date: str, summary: bool = True) -> Any:
    """Get daily Body Battery reports (charged, drained, min/max, feedback) for a date range (YYYY-MM-DD)."""
    data = await garmin_get(
        "/wellness-service/wellness/bodyBattery/reports/daily",
        {"startDate": start_date, "endDate": end_date},
    )
    if summary and isinstance(data, list):
        return [_summarize_body_battery_entry(d) for d in data if isinstance(d, dict)]
    if summary and isinstance(data, dict) and "bodyBatteryValuesArray" in data:
        return _summarize_body_battery_entry(data)
    return data


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_stress(start_date: str, end_date: str) -> Any:
    """Get daily stress statistics for a date range (YYYY-MM-DD)."""
    return await garmin_get(f"/usersummary-service/stats/stress/daily/{start_date}/{end_date}")


# =====================================================================
# 4. HEART RATE & SPO2
# =====================================================================

@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_heart_rate(calendar_date: str, summary: bool = True) -> Any:
    """Get daily heart rate (including resting HR) and heart rate zones for a date (YYYY-MM-DD). Set summary=False for full raw payload."""
    daily = await garmin_get("/wellness-service/wellness/dailyHeartRate", {"date": calendar_date})
    zones = await garmin_get("/biometric-service/heartRateZones/v2")
    if not summary:
        return {"dailyHeartRate": daily, "heartRateZones": zones}

    compact_daily = (
        {
            "calendarDate": daily.get("calendarDate"),
            "restingHeartRate": daily.get("restingHeartRate"),
            "minHeartRate": daily.get("minHeartRate"),
            "maxHeartRate": daily.get("maxHeartRate"),
            "lastSevenDaysAvgRestingHeartRate": daily.get("lastSevenDaysAvgRestingHeartRate"),
        }
        if isinstance(daily, dict)
        else daily
    )
    compact_zones = (
        [
            {
                "sport": z.get("sport"),
                "trainingMethod": z.get("trainingMethod"),
                "restingHeartRateUsed": z.get("restingHeartRateUsed"),
                "lactateThresholdHeartRateUsed": z.get("lactateThresholdHeartRateUsed"),
                "zone1Floor": z.get("zone1Floor"),
                "zone2Floor": z.get("zone2Floor"),
                "zone3Floor": z.get("zone3Floor"),
                "zone4Floor": z.get("zone4Floor"),
                "zone5Floor": z.get("zone5Floor"),
                "maxHeartRateUsed": z.get("maxHeartRateUsed"),
            }
            for z in zones
            if isinstance(z, dict)
        ]
        if isinstance(zones, list)
        else zones
    )
    return {"dailyHeartRate": compact_daily, "heartRateZones": compact_zones}


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_spo2(calendar_date: str) -> Any:
    """Get blood oxygen saturation (SpO2) and acclimation for a date (YYYY-MM-DD)."""
    return await garmin_get(f"/wellness-service/wellness/daily/spo2acclimation/{calendar_date}")


# =====================================================================
# 5. VO2 MAX, FITNESS AGE, WEIGHT
# =====================================================================

@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_fitness_metrics(start_date: str, end_date: str, calendar_date: str | None = None) -> Any:
    """Get VO2 Max (maxMet) for a date range and optional Fitness Age for a calendar_date (YYYY-MM-DD)."""
    result: dict[str, Any] = {
        "vo2max": await garmin_get(f"/metrics-service/metrics/maxmet/daily/{start_date}/{end_date}")
    }
    if calendar_date:
        result["fitnessAge"] = await garmin_get(f"/fitnessage-service/fitnessage/v2/{calendar_date}")
    return result


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_weight(start_date: str, end_date: str, include_goals: bool = False) -> Any:
    """Get weight and body composition entries for a date range (YYYY-MM-DD), optionally including weight goals."""
    res: dict[str, Any] = {
        "all": await garmin_get(f"/weight-service/weight/all/{start_date}/{end_date}"),
        "range": await garmin_get(f"/weight-service/weight/range/{start_date}/{end_date}"),
    }
    if include_goals:
        res["goals"] = await garmin_get(f"/goal-service/goal/user/effective/weightgoal/{start_date}/{end_date}")
    return res


# =====================================================================
# 6. DAILY SUMMARIES, STEPS, HYDRATION, NUTRITION
# =====================================================================

@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_daily_summary(
    calendar_date: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
) -> Any:
    """Get full daily health summary (calories, steps, HR, stress, respiration) for a date or range (YYYY-MM-DD)."""
    if start_date and end_date:
        return await garmin_get(
            "/usersummary-service/v2/dailysummaries",
            {"startDate": start_date, "endDate": end_date},
        )
    return await garmin_get("/usersummary-service/usersummary/daily", {"calendarDate": calendar_date})


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_steps_and_hydration(start_date: str, end_date: str) -> Any:
    """Get daily steps and hydration statistics for a date range (YYYY-MM-DD)."""
    return {
        "steps": await garmin_get(f"/usersummary-service/stats/steps/daily/{start_date}/{end_date}"),
        "hydration": await garmin_get(f"/usersummary-service/stats/hydration/daily/{start_date}/{end_date}"),
    }


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_nutrition_logs(date: str) -> Any:
    """Get food/nutrition logs for a specific date (YYYY-MM-DD)."""
    return await garmin_get(f"/nutrition-service/food/logs/{date}")


# =====================================================================
# 7. USER PROFILE & WOMEN'S HEALTH
# =====================================================================

@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_user_profile() -> Any:
    """Get Garmin Connect user profile settings."""
    return await garmin_get("/userprofile-service/userprofile/settings")


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_menstrual_cycle(calendar_date: str, detailed: bool = False) -> Any:
    """Get menstrual cycle summary or detailed day view for a date (YYYY-MM-DD)."""
    endpoint = "dayview" if detailed else "summary"
    return await garmin_get(f"/periodichealth-service/menstrualcycle/{endpoint}/{calendar_date}")


# =====================================================================
# 8. AGGREGATED PERIOD SUMMARY (AI AGENT HELPER)
# =====================================================================

async def _safe_garmin_get(path: str, params: dict[str, Any] | None = None) -> Any:
    try:
        return await garmin_get(path, params)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 400:
            return []
        raise


@mcp.tool(annotations=READ_ONLY_ANNOTATIONS)
async def get_period_summary(start_date: str, end_date: str) -> Any:
    """Aggregate activity volume, sleep average, HRV, resting HR, and stress for a date range (YYYY-MM-DD)."""
    activities, sleep_data, hrv_data, stress_data = await asyncio.gather(
        garmin_get(
            "/activitylist-service/activities/search/activities",
            {"start": 0, "limit": 100, "startDate": start_date, "endDate": end_date},
        ),
        garmin_get(
            "/sleep-service/sleep/dailySleepSummariesByDate",
            {"startDate": start_date, "endDate": end_date},
        ),
        garmin_get(f"/hrv-service/hrv/daily/{start_date}/{end_date}"),
        _safe_garmin_get(f"/usersummary-service/stats/stress/daily/{start_date}/{end_date}"),
    )

    act_list = activities if isinstance(activities, list) else []
    total_duration_hours = round(sum(a.get("duration", 0) for a in act_list) / 3600, 2)
    total_distance_km = round(sum(a.get("distance", 0) for a in act_list) / 1000, 2)

    sleep_list = sleep_data if isinstance(sleep_data, list) else []
    sleep_secs = [d.get("sleepTimeSeconds", 0) for d in sleep_list if isinstance(d, dict) and d.get("sleepTimeSeconds")]
    avg_sleep_hours = round(sum(sleep_secs) / len(sleep_secs) / 3600, 2) if sleep_secs else None

    rhr_vals = [d.get("restingHeartRate") for d in sleep_list if isinstance(d, dict) and d.get("restingHeartRate") is not None]
    avg_rhr = round(sum(rhr_vals) / len(rhr_vals), 1) if rhr_vals else None

    hrv_sums = hrv_data.get("hrvSummaries", []) if isinstance(hrv_data, dict) else []
    hrv_vals = [s.get("lastNightAvg") for s in hrv_sums if s.get("lastNightAvg") is not None]
    balanced_days = sum(1 for s in hrv_sums if s.get("status") == "BALANCED")

    stress_list = stress_data if isinstance(stress_data, list) else []
    stress_vals = [
        d["values"]["overallStressLevel"]
        for d in stress_list
        if isinstance(d, dict)
        and isinstance(d.get("values"), dict)
        and d["values"].get("overallStressLevel") is not None
    ]
    avg_stress = round(sum(stress_vals) / len(stress_vals), 1) if stress_vals else None

    return {
        "startDate": start_date,
        "endDate": end_date,
        "activities": {
            "count": len(act_list),
            "totalDurationHours": total_duration_hours,
            "totalDistanceKm": total_distance_km,
        },
        "sleep": {
            "days": len(sleep_secs),
            "avgHours": avg_sleep_hours,
        },
        "hrv": {
            "days": len(hrv_sums),
            "avgLastNightMs": round(sum(hrv_vals) / len(hrv_vals), 1) if hrv_vals else None,
            "balancedDays": balanced_days,
        },
        "restingHeartRate": {
            "days": len(rhr_vals),
            "avgBpm": avg_rhr,
        },
        "stress": {
            "days": len(stress_vals),
            "avgOverallLevel": avg_stress,
        },
    }


# =====================================================================
# HTTP BEARER AUTH & RATE LIMIT MIDDLEWARE
# =====================================================================

RATE_LIMIT_MAX_REQUESTS = 60
RATE_LIMIT_WINDOW_SECONDS = 60.0


class BearerAuthMiddleware(BaseHTTPMiddleware):
    def __init__(self, app) -> None:
        super().__init__(app)
        self._request_timestamps: deque[float] = deque()

    async def dispatch(self, request, call_next):
        auth = request.headers.get("Authorization", "")
        expected = f"Bearer {MCP_AUTH_TOKEN}"
        if not hmac.compare_digest(auth, expected):
            return JSONResponse({"error": "Unauthorized"}, status_code=401)

        now = time.monotonic()
        while self._request_timestamps and (now - self._request_timestamps[0]) > RATE_LIMIT_WINDOW_SECONDS:
            self._request_timestamps.popleft()
        if len(self._request_timestamps) >= RATE_LIMIT_MAX_REQUESTS:
            return JSONResponse({"error": "Too Many Requests"}, status_code=429)
        self._request_timestamps.append(now)

        return await call_next(request)


@contextlib.asynccontextmanager
async def lifespan(app: Starlette):
    global _http_client
    _http_client = httpx.AsyncClient(base_url=GARMIN_BASE_URL, timeout=25.0)
    try:
        async with mcp.session_manager.run():
            yield
    finally:
        await _http_client.aclose()
        _http_client = None


app = Starlette(
    routes=[Mount("/", app=mcp.streamable_http_app())],
    lifespan=lifespan,
)
app.add_middleware(BearerAuthMiddleware)
