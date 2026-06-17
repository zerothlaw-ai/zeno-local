"""zeno-local — a thin local companion daemon for the zeno cloud UI.

It imports the user's installed ``humex`` library and exposes it over a loopback
HTTP server (the Zeno Compute Protocol) so the cloud-hosted zeno SPA can run
simulate / evaluate / convert against the user's *local* humex — including any
custom monitors, operators, or converters they've installed.

humex stays a pure library (it does not serve); zeno-local is the process that
owns the server. Point zeno at it with ``?mode=local``.
"""

__version__ = "0.1.0"

from .app import DEFAULT_HOST, DEFAULT_PORT, run_server

__all__ = ["run_server", "DEFAULT_HOST", "DEFAULT_PORT", "__version__"]
