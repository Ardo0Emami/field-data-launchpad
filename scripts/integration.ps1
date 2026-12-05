if (-not (Test-Path .env.test)) { uv run launchpad env init --example .env.test.example --out .env.test }
$env:ENV_FILE = ".env.test"
docker compose --env-file .env.test -p fdl-test --profile test up -d --build --wait
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
uv run pytest tests/integration -q -m integration
exit $LASTEXITCODE
