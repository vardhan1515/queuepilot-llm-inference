import argparse

import uvicorn

from queuepilot.gateway import create_app


def main() -> None:
    parser = argparse.ArgumentParser(prog="queuepilot")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--worker-port", type=int, default=8001)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or not 1 <= args.worker_port <= 65535:
        parser.error("ports must be between 1 and 65535")
    uvicorn.run(
        create_app(args.worker_port),
        host="127.0.0.1",
        port=args.port,
        timeout_graceful_shutdown=5,
    )


if __name__ == "__main__":
    main()
