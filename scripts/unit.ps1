uv run pytest tests/unit -q -m "not integration"
exit $LASTEXITCODE
