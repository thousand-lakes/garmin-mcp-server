# Garmin Connect Personal MCP Server (Cloud Run)

## Architecture & Authentication
- **Upstream API**: `https://personal.connectapi.garmin.com`
- **OAuth2 Token Exchange**: `POST /personalapitoken-service/personal-api/personal-api-key/token` with header `Authorization: ApiKey <GARMIN_API_KEY>` and `Accept: */*`. The returned `access_token` is cached in memory (`GarminTokenManager`) and sent on all GET requests as `Authorization: Bearer <access_token>`.
- **MCP Server Auth**: Incoming requests are validated against `Authorization: Bearer <MCP_AUTH_TOKEN>` via `BearerAuthMiddleware` using constant-time comparison.

## Google Cloud Secret Manager
Two secrets are required in GCP Secret Manager:
1. `garmin_connect` — Garmin Connect Personal API Key (mounted as `GARMIN_API_KEY`).
2. `garmin_mcp` — Bearer token for authenticating MCP clients (mounted as `MCP_AUTH_TOKEN`).

## IAM Permissions for Cloud Run Service Account
Before the first deployment, grant `roles/secretmanager.secretAccessor` to the Cloud Run runtime service account:

```bash
PROJECT_ID=$(gcloud config get-value project)
PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format="value(projectNumber)")
SA_EMAIL="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

for SECRET in garmin_connect garmin_mcp; do
  gcloud secrets add-iam-policy-binding $SECRET \
    --member="serviceAccount:${SA_EMAIL}" \
    --role="roles/secretmanager.secretAccessor"
done
```

## Deploy to Cloud Run

```bash
gcloud run deploy garmin-mcp \
  --source . \
  --region europe-north1 \
  --allow-unauthenticated \
  --max-instances=2 \
  --set-secrets="GARMIN_API_KEY=garmin_connect:latest,MCP_AUTH_TOKEN=garmin_mcp:latest"
```
