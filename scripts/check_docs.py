"""Check repository-relative Markdown links and keep the research input local."""

import re
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    tracked = set(
        subprocess.check_output(["git", "ls-files", "-z"], cwd=root, text=True).split("\0")
    )
    errors = []
    if "deep-research-report.md" in tracked:
        errors.append("The personal research report must stay outside Git history.")

    for name in sorted(tracked):
        if name != "README.md" and not (name.startswith("docs/") and name.endswith(".md")):
            continue
        source = root / name
        for target in re.findall(r"\]\(([^\s)]+)\)", source.read_text(encoding="utf-8")):
            url = urlsplit(target)
            if url.scheme or url.netloc or not url.path:
                continue
            destination = (source.parent / unquote(url.path)).resolve()
            if not destination.is_relative_to(root) or destination.relative_to(root).as_posix() not in tracked:
                errors.append(f"{name}: link target is outside the tracked files: {target}")

    for error in errors:
        print(error)
    if not errors:
        print("Tracked Markdown link targets and research-file exclusion passed.")
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
