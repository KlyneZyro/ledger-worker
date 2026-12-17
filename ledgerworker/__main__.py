"""python -m ledgerworker {api|worker|monitor|migrate|healthcheck}"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time

from .config import get_settings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ledgerworker")
    parser.add_argument("command", choices=["api", "worker", "monitor", "migrate", "healthcheck"])
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--once", action="store_true", help="monitor: run one check and exit")
    args = parser.parse_args(argv)
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()

    from .db import migrate
    if args.command == "migrate":
        migrate(settings.database_url)
    elif args.command == "api":
        import uvicorn

        from .api import create_app
        uvicorn.run(create_app(settings), host=args.host, port=args.port)
    elif args.command == "worker":
        from .worker import Worker
        migrate(settings.database_url)
        Worker(settings).run()
    elif args.command == "monitor":
        from .monitor import run
        run(settings, once=args.once)
    elif args.command == "healthcheck":
        # Docker HEALTHCHECK for the worker container: heartbeat file is fresh.
        path = settings.heartbeat_file
        max_age = settings.heartbeat_seconds * 3
        if not path or not os.path.exists(path) or time.time() - os.path.getmtime(path) > max_age:
            print("worker heartbeat stale", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
