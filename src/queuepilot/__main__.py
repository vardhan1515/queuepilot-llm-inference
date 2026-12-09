import argparse

import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(prog="queuepilot")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    uvicorn.run("queuepilot.gateway:app", host="127.0.0.1", port=args.port)


if __name__ == "__main__":
    main()
