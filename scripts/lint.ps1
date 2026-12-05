$ErrorActionPreference = "Stop"
uv run ruff check src tests
if ($LASTEXITCODE) { exit $LASTEXITCODE }
uv run ruff format --check src tests
exit $LASTEXITCODE
