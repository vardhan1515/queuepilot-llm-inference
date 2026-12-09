"""Create a local environment file with fresh credentials for the Compose demo."""

import argparse
import os
import secrets
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path(".env.queuepilot"))
    args = parser.parse_args()
    names = (
        "QUEUEPILOT_DB_PASSWORD",
        "QUEUEPILOT_ADMIN_KEY",
        "QUEUEPILOT_INTERACTIVE_KEY",
        "QUEUEPILOT_BATCH_KEY",
    )
    try:
        fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            for name in names:
                file.write(f"{name}={secrets.token_urlsafe(32)}\n")
    except FileExistsError:
        parser.error(
            "The environment file already exists. Reuse it or choose a new path."
        )
    print(f"Wrote local credentials to {args.output}")


if __name__ == "__main__":
    main()
