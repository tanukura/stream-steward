"""CLI entry point for Stream Steward (`stream-steward` launches on Bento port 8770)."""

from __future__ import annotations

import threading
import time
import webbrowser

import httpx
import typer
import uvicorn
from rich.console import Console
from tanukura_bento import BENTO_PORTS

from stream_steward.api import create_app

app = typer.Typer(
    name="stream-steward",
    help="Upstream drift analyzer and wrapper sync pipeliner (Tanukura Bento Suite).",
    invoke_without_command=True,
)
console = Console()
DEFAULT_PORT = BENTO_PORTS["stream-steward"]


def _launch(host: str, port: int, open_browser: bool) -> None:
    url = f"http://{host}:{port}"
    console.print(f"[bold cyan]Stream Steward[/bold cyan] (Tanukura Bento) starting at [link={url}]{url}[/link]")
    if open_browser:
        def _open() -> None:
            time.sleep(1.0)
            webbrowser.open(url)
        threading.Thread(target=_open, daemon=True).start()
    uvicorn.run(create_app(host=host, port=port, register_bento=True), host=host, port=port, log_level="warning")


@app.callback()
def main(
    ctx: typer.Context,
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(DEFAULT_PORT, "--port", "-p"),
    no_browser: bool = typer.Option(False, "--no-browser"),
) -> None:
    if ctx.invoked_subcommand is None:
        _launch(host, port, open_browser=not no_browser)


@app.command()
def serve(
    host: str = typer.Option("127.0.0.1", "--host"),
    port: int = typer.Option(DEFAULT_PORT, "--port", "-p"),
    no_browser: bool = typer.Option(False, "--no-browser"),
) -> None:
    """Start the Stream Steward server and register with Tanukura Bento Suite."""
    _launch(host, port, open_browser=not no_browser)


@app.command()
def status(url: str = typer.Option(f"http://127.0.0.1:{DEFAULT_PORT}", "--url")) -> None:
    """Print live Stream Steward overview and connected Bento peers."""
    try:
        ov = httpx.get(f"{url.rstrip('/')}/api/overview", timeout=4.0).json()
    except Exception as exc:
        console.print(f"[red]Stream Steward unreachable at {url}:[/red] {exc}")
        raise typer.Exit(code=1) from None
    c = ov.get("counts", {})
    console.print(
        f"[cyan]Stream Steward[/cyan] · streams={c.get('total', 0)} · drifted={c.get('drifted', 0)} "
        f"· breaking={c.get('breaking', 0)} · bento_peers={c.get('peers', 0)}"
    )


if __name__ == "__main__":
    app()
