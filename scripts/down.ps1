# Volumes are kept.
if (Test-Path .env) { docker compose --env-file .env --profile demo down }
if (Test-Path .env.test) {
  $env:ENV_FILE = ".env.test"
  docker compose --env-file .env.test -p fdl-test --profile test down
}
exit $LASTEXITCODE
