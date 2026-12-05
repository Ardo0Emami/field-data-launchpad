from pathlib import Path
from typing import Annotated

import typer

from launchpad import __version__
from launchpad.buildinfo import build_id
from launchpad.envinit import init_env

app = typer.Typer(no_args_is_help=True)
env_app = typer.Typer(no_args_is_help=True, help="Environment files.")
app.add_typer(env_app, name="env")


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


def _version(value: bool) -> None:
    if value:
        typer.echo(f"launchpad {__version__} ({build_id()})")
        raise typer.Exit()


@app.callback()
def main(
    version: bool = typer.Option(False, "--version", callback=_version, is_eager=True, help="Show version."),
) -> None:
    """Field Data Launchpad."""
