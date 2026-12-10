"""Regenerate the small paired-token samples from pinned Azure CSV ranges."""

import argparse
import csv
import gzip
import hashlib
import json
from pathlib import Path

import httpx


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_bytes())
    args.output.mkdir(parents=True, exist_ok=True)
    with httpx.Client(follow_redirects=True, timeout=20) as client:
        for profile, source in manifest["profiles"].items():
            pairs: list[tuple[int, int]] = []
            for block in source["ranges"]:
                first, last = block["start"], block["end"]
                expected_range = f"bytes {first}-{last}/{source['upstream_size']}"
                headers = {
                    "Range": f"bytes={first}-{last}",
                    "Accept-Encoding": "identity",
                }
                with client.stream("GET", source["url"], headers=headers) as response:
                    if response.status_code != 206 or (
                        response.headers.get("Content-Range") != expected_range
                        or response.headers.get("Content-Length")
                        != str(last - first + 1)
                    ):
                        raise ValueError(
                            f"Unexpected Azure range for {profile}: {first}"
                        )
                    raw = response.read()
                if hashlib.sha256(raw).hexdigest() != block["range_sha256"]:
                    raise ValueError(f"Azure range hash changed for {profile}: {first}")
                lines = raw.decode("ascii").splitlines()[1:-1]
                pairs.extend(
                    (int(prompt), int(output))
                    for _, prompt, output in csv.reader(lines)
                )
            payload = (json.dumps(pairs, separators=(",", ":")) + "\n").encode()
            if len(pairs) != source["rows"] or (
                hashlib.sha256(payload).hexdigest() != source["pairs_sha256"]
            ):
                raise ValueError(f"Azure token-pair archive mismatch for {profile}")
            (args.output / f"{profile}.json.gz").write_bytes(
                gzip.compress(payload, mtime=0)
            )
            print(f"{profile}: reproduced {len(pairs)} token pairs")


if __name__ == "__main__":
    main()
