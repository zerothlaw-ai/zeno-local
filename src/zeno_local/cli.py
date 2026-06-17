"""``zeno-local`` CLI — serve the user's local humex to a zeno frontend."""

import click

from .app import DEFAULT_HOST, DEFAULT_PORT, run_server


@click.command()
@click.option(
    "--host",
    default=DEFAULT_HOST,
    show_default=True,
    help="Interface to bind. Keep the loopback default unless you know why "
    "you're exposing it on the network.",
)
@click.option(
    "--port",
    default=DEFAULT_PORT,
    show_default=True,
    type=int,
    help="Port to listen on.",
)
@click.option(
    "--cors-origin",
    default="*",
    show_default=True,
    help="Allowed browser origin (e.g. https://zeno.dev.zerothlaw.io). "
    "Default '*' echoes the request origin — convenient for local dev.",
)
def main(host: str, port: int, cors_origin: str) -> None:
    """Expose your local humex to the zeno cloud UI.

    Point zeno at this server with ``?mode=local`` (and ``?localUrl=`` if you
    changed host/port). Works from an HTTPS-deployed zeno in Chrome and Firefox
    via the loopback mixed-content exemption; Safari blocks it.

    \b
    Example:
        zeno-local
        zeno-local --port 9100 --cors-origin https://zeno.dev.zerothlaw.io
    """
    run_server(host=host, port=port, allow_origin=cors_origin)


if __name__ == "__main__":
    main()
