import typer

from launchpad import __version__
from launchpad.buildinfo import build_id

app = typer.Typer(no_args_is_help=True)


def _version(value: bool) -> None:
    if value:
        typer.echo(f"launchpad {__version__} ({build_id()})")
        raise typer.Exit()


@app.callback()
def main(
    version: bool = typer.Option(False, "--version", callback=_version, is_eager=True, help="Show version."),
) -> None:
    """Field Data Launchpad."""
