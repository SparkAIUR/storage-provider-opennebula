#!/usr/bin/env python3
"""Parse CSI release tags. No local imports, so guards and receipt validation can both use it."""

import re
from typing import NamedTuple, Optional

NUMBER = r"(?:0|[1-9][0-9]*)"
OPENNEBULA_74_PATCH = re.compile(rf"7\.4\.{NUMBER}")
PATCH = rf"{NUMBER}\.{NUMBER}\.{NUMBER}"
# Stable: v0.6.0. Legacy candidate: v0.6.0-rc.4. Canonical candidate: v0.6.0-rc.1.one.7.4.2,
# whose trailing identifiers name the exact OpenNebula patch the candidate targets.
# [0-9] keeps the grammar ASCII; the whole tag is valid SemVer after the leading "v".
TAG = re.compile(
    rf"v(?P<stable>{PATCH})"
    rf"(?:-rc\.(?P<rc>[1-9][0-9]*)(?:\.one\.(?P<target>{OPENNEBULA_74_PATCH.pattern}))?)?"
)


class ReleaseTag(NamedTuple):
    tag: str
    stable_version: str
    rc: Optional[int]
    target: Optional[str]

    @property
    def stable(self):
        return self.rc is None

    def matches_provider(self, version):
        if self.tag == "v0.6.0-rc.4.one.7.4.0":
            return False
        if self.tag == "v0.6.0-rc.1" and version == "7.4.2":
            return False
        target = "7.4.0" if self.tag == "v0.6.0-rc.4" else self.target
        return target in (None, version)

    @property
    def base_version(self):
        """Chart-style version without the embedded OpenNebula target."""
        return self.stable_version if self.stable else f"{self.stable_version}-rc.{self.rc}"


def parse_release_tag(tag):
    match = TAG.fullmatch(tag) if isinstance(tag, str) else None
    if not match:
        raise ValueError("expected a canonical CSI release tag")
    rc = match["rc"]
    return ReleaseTag(tag, match["stable"], int(rc) if rc else None, match["target"])


def parse_candidate_chart_version(version):
    tag = parse_release_tag("v" + version if isinstance(version, str) else None)
    if tag.stable:
        raise ValueError("expected a CSI release candidate chart version")
    return tag
