#!/usr/bin/env python3
"""Parse CSI release tags. Standard library only, so publication guards can import it."""

import re
from typing import NamedTuple, Optional

from upgrade_evidence import require

NUMBER = r"(?:0|[1-9][0-9]*)"
PATCH = rf"{NUMBER}\.{NUMBER}\.{NUMBER}"
# Stable: v0.6.0. Legacy candidate: v0.6.0-rc.4. Canonical candidate: v0.6.0-rc.1.one.7.4.2,
# whose trailing identifiers name the exact OpenNebula patch the candidate targets.
# [0-9] keeps the grammar ASCII; the whole tag is valid SemVer after the leading "v".
TAG = re.compile(
    rf"v(?P<stable>{PATCH})(?:-rc\.(?P<rc>[1-9][0-9]*)(?:\.one\.(?P<target>{PATCH}))?)?"
)


class ReleaseTag(NamedTuple):
    tag: str
    stable_version: str
    rc: Optional[int]
    target: Optional[str]

    @property
    def stable(self):
        return self.rc is None

    @property
    def base_version(self):
        """Chart-style version without the embedded OpenNebula target."""
        return self.stable_version if self.stable else f"{self.stable_version}-rc.{self.rc}"


def parse_release_tag(tag):
    match = TAG.fullmatch(tag) if isinstance(tag, str) else None
    require(match, "expected a canonical CSI release tag")
    rc = match["rc"]
    return ReleaseTag(tag, match["stable"], int(rc) if rc else None, match["target"])
