#!/usr/bin/env python3
"""Verify a Buildx `imagetools inspect --format '{{json .Manifest}}'` readback.

The input is the structured manifest descriptor Buildx prints for that format:
a JSON object with `mediaType`, `digest` and `size`. Only the exact `digest`
field is compared. Anything else - text output, a missing or malformed digest,
or a different digest - fails closed. Reads only local files; never contacts a
registry and never writes tags.
"""

import argparse
import re
import sys
from pathlib import Path

from evidence_input import strict_json_loads

OCI_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


def manifest_digest(data, expected):
    if not OCI_DIGEST.fullmatch(expected or ""):
        raise ValueError("expected digest is not a complete sha256 OCI digest")
    try:
        descriptor = strict_json_loads(data)
    except (TypeError, ValueError):
        raise ValueError("registry readback is not a JSON manifest descriptor") from None
    if not isinstance(descriptor, dict):
        raise ValueError("registry readback is not a JSON manifest descriptor")
    media_type = descriptor.get("mediaType")
    if not isinstance(media_type, str) or not media_type:
        raise ValueError("registry readback has no manifest media type")
    digest = descriptor.get("digest")
    if not isinstance(digest, str) or not OCI_DIGEST.fullmatch(digest):
        raise ValueError("registry readback has no complete sha256 manifest digest")
    if digest != expected:
        raise ValueError("registry manifest digest differs from the qualified image")
    return digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected", required=True)
    parser.add_argument("readback", type=Path)
    args = parser.parse_args()
    try:
        print(manifest_digest(args.readback.read_bytes(), args.expected))
    except (ValueError, OSError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    sys.exit(main())
