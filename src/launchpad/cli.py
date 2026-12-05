import json
import os
from dataclasses import asdict
from pathlib import Path
from typing import Annotated, Any

import typer

from launchpad import __version__
from launchpad.buildinfo import build_id
from launchpad.config.loader import load_config
from launchpad.control.migrate import db_app
from launchpad.discover import discover_package
from launchpad.doctor import exit_code, render_table, run_checks
from launchpad.envinit import init_env
from launchpad.validate import validate_configs

app = typer.Typer(no_args_is_help=True)
env_app = typer.Typer(no_args_is_help=True, help="Environment files.")
app.add_typer(env_app, name="env")
app.add_typer(db_app, name="db", help="Database migrations.")


@env_app.command("init")
def env_init(
    example: Annotated[Path, typer.Option("--example")] = Path(".env.example"),
    out: Annotated[Path, typer.Option("--out")] = Path(".env"),
    force: Annotated[bool, typer.Option("--force")] = False,
) -> None:
    """Create an env file from an example, filling fixture credentials."""
    try:
        init_env(example, out, force)
    except FileExistsError:
        typer.echo(f"{out} exists; use --force to overwrite", err=True)
        raise typer.Exit(2) from None
    typer.echo(str(out))


@app.command()
def doctor(
    quick: Annotated[bool, typer.Option("--quick", help="Skip the conditional-write self-test.")] = False,
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Check mode guards, PostgreSQL and the object store."""
    rows = run_checks(os.environ, quick)
    typer.echo(json.dumps([asdict(r) for r in rows]) if as_json else render_table(rows))
    raise typer.Exit(exit_code(rows))


def _text_discover(rep: dict[str, Any]) -> str:
    lines = [f"delimiter {rep['delimiter']}"]
    for f in rep["files"]:
        lines.append(f"{f['name']}  bytes={f['bytes']} rows={f['rows']} duplicate_rows={f['duplicate_rows']}")
        lines += [
            f"  {c['name']:<16}{c['observed_type']:<10}nulls={c['nulls']} distinct={c['distinct']}"
            for c in f["columns"]
        ]
    return "\n".join(lines + [f"warning: {w}" for w in rep["warnings"]])


@app.command()
def discover(
    package: Annotated[Path, typer.Option("--package")],
    delimiter: Annotated[str | None, typer.Option("--delimiter")] = None,
    config: Annotated[Path | None, typer.Option("--config")] = None,
    fmt: Annotated[str, typer.Option("--format")] = "json",
) -> None:
    """Profile the CSV files of a package directory."""
    if delimiter not in (None, ",", ";") or fmt not in ("json", "text"):
        typer.echo("bad --delimiter or --format", err=True)
        raise typer.Exit(2)
    try:
        rep = discover_package(package, delimiter, load_config(config) if config else None)
    except Exception as e:  # unreadable dir or invalid config: bad arguments
        typer.echo(f"discover failed: {type(e).__name__}", err=True)
        raise typer.Exit(2) from None
    typer.echo(json.dumps(rep) if fmt == "json" else _text_discover(rep))


@app.command("validate-config")
def validate_config(
    paths: Annotated[list[Path], typer.Argument()],
    fmt: Annotated[str, typer.Option("--format")] = "json",
) -> None:
    """Validate tenant config files."""
    if fmt not in ("json", "text"):
        typer.echo("bad --format", err=True)
        raise typer.Exit(2)
    rep = validate_configs(paths)
    if fmt == "json":
        typer.echo(json.dumps(rep))
    else:
        for r in rep["results"]:
            status = "ok" if r["valid"] else "FAIL"
            typer.echo(f"{status}  {r['path']}  {r['tenant'] or '-'}  {(r['config_hash'] or '-')[:12]}")
            for e in r["errors"]:
                typer.echo(f"      {e['loc'] or '-'}: {e['type']}: {e['msg']}")
    raise typer.Exit(0 if all(r["valid"] for r in rep["results"]) else 2)


def _version(value: bool) -> None:
    if value:
        typer.echo(f"launchpad {__version__} ({build_id()})")
        raise typer.Exit()


@app.callback()
def main(
    version: bool = typer.Option(False, "--version", callback=_version, is_eager=True, help="Show version."),
) -> None:
    """Field Data Launchpad."""
