if (-not (Test-Path .env)) { uv run launchpad env init --example .env.example --out .env }
docker compose --env-file .env --profile demo up -d --build --wait
if ($LASTEXITCODE -eq 0) { docker compose --env-file .env --profile demo run --rm app launchpad doctor }
exit $LASTEXITCODE
