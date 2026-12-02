# Garmin Connect Personal MCP Server

A lean, production-ready **Model Context Protocol (MCP)** server for the [Garmin Connect Personal API](https://developer.garmin.com/gc-developer-program/personal/swagger-docs/), built with Python, FastMCP, and Starlette for deployment on Google Cloud Run.

## Features

- **19 MCP Tools** covering activities, sleep, HRV, Body Battery, stress, heart rate, SpO2, VO2 Max, fitness age, weight, daily summaries, steps, hydration, nutrition, user profile, menstrual cycle, and `get_period_summary` aggregations.
- **Explicit MCP `ToolAnnotations`**: All 19 tools declare `readOnlyHint=True`, `destructiveHint=False`, `idempotentHint=True`, and `openWorldHint=True`.
- **OAuth2 Token Management**: Automatically exchanges a Garmin Personal API Key for an `access_token` (`GarminTokenManager`) and refreshes it on expiry or `401`.
- **Token-Efficient Payloads**: Heavy endpoints (`get_activity_details`, `get_sleep`, `get_body_battery`, `get_heart_rate`) default to `summary=True` to strip large time-series arrays while keeping `summary=False` available for raw data.
- **Over-Requesting & Rate-Limit Protection**:
  - In-memory TTL cache (`300s` for today's UTC date, `3600s` for historical dates, bounded to `500` entries).
  - Outbound concurrency cap (`asyncio.Semaphore(4)`) with exponential backoff retries on `429`, `502`, and `503`.
  - Inbound sliding-window rate limiter (`60` requests / `60s`) and constant-time Bearer token auth (`BearerAuthMiddleware`).

## Project Structure

```text
garmin-mcp-server/
├── server.py               # FastMCP server, Garmin OAuth2 client, caching, and auth middleware
├── requirements.txt        # Python dependencies
├── Dockerfile              # Container image for Cloud Run
├── .dockerignore           # Files excluded from Docker build
├── DEPLOY.md               # IAM setup and Cloud Run deployment guide
├── LICENSE                 # MIT License
└── test_agent_requests.py  # End-to-end AI agent simulation tests
```

## Deployment (Google Cloud Run)

See [DEPLOY.md](DEPLOY.md) for Secret Manager and IAM setup, then deploy:

```bash
gcloud run deploy garmin-mcp \
  --source . \
  --region europe-north1 \
  --allow-unauthenticated \
  --max-instances=2 \
  --set-secrets="GARMIN_API_KEY=garmin_connect:latest,MCP_AUTH_TOKEN=garmin_mcp:latest"
```

## Connecting an MCP Client

- **URL**: `https://<YOUR_SERVICE_URL>/mcp`
- **Header**: `Authorization: Bearer <MCP_AUTH_TOKEN>`

## Running Tests

```bash
export GARMIN_MCP_URL="https://<YOUR_SERVICE_URL>/mcp"
export MCP_AUTH_TOKEN="<YOUR_MCP_AUTH_TOKEN>"
python3 test_agent_requests.py
```
