#!/usr/bin/env python3
"""Download a build asset with resumable retries."""

import sys
import time
from pathlib import Path

import requests


def main() -> None:
    url, filename = sys.argv[1], sys.argv[2]
    target = Path(filename)
    target.parent.mkdir(parents=True, exist_ok=True)
    session = requests.Session()
    session.trust_env = False
    for attempt in range(10):
        try:
            current = target.stat().st_size if target.exists() else 0
            headers = {"Range": f"bytes={current}-"} if current else {}
            response = session.get(url, headers=headers, stream=True, timeout=60)
            if response.status_code >= 400:
                raise RuntimeError(f"HTTP {response.status_code}")
            mode = "ab" if current and response.status_code == 206 else "wb"
            with target.open(mode) as handle:
                for chunk in response.iter_content(1024 * 1024):
                    handle.write(chunk)
            print(target)
            return
        except (requests.RequestException, OSError) as error:
            print(f"retry {attempt + 1}: {type(error).__name__}", file=sys.stderr)
            time.sleep(attempt + 1)
    raise SystemExit(f"download failed: {url}")


if __name__ == "__main__":
    main()
