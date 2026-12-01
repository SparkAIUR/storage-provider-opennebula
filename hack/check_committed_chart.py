#!/usr/bin/env python3
"""Match qualification evidence to the committed chart before publication steps."""

import argparse
import subprocess
from pathlib import Path

import yaml

from evidence_input import EvidenceError, require, strict_json_loads
from release_version import parse_candidate_chart_version


def require_chart_identity(chart, version):
    candidate = parse_candidate_chart_version(version)
    require(
        isinstance(chart, dict)
        and chart.get("version") == version
        and chart.get("appVersion") == candidate.tag,
        "committed chart metadata differs from the qualified candidate",
    )
    return chart["version"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--source-commit", required=True)
    parser.add_argument("--stable", action="store_true")
    args = parser.parse_args()
    try:
        evidence = strict_json_loads(args.evidence.read_bytes())
        commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        tree = subprocess.check_output(["git", "rev-parse", f"{commit}^{{tree}}"], text=True).strip()
        require(
            evidence["sourceCommit"] == commit == args.source_commit and evidence["sourceTree"] == tree,
            "qualified candidate differs from the checked-out source",
        )
        metadata = subprocess.check_output(["git", "show", f"{tree}:helm/opennebula-csi/Chart.yaml"])
        version = require_chart_identity(yaml.safe_load(metadata), evidence["chartVersion"])
        if args.stable:
            require(
                version != "0.6.0-rc.1.one.7.4.2",
                "stable publication is on hold for the OpenNebula 7.4.2 RC1 candidate",
            )
    except EvidenceError as exc:
        parser.exit(1, f"{exc}\n")
    except (OSError, subprocess.CalledProcessError, yaml.YAMLError, KeyError, TypeError, ValueError, RecursionError):
        parser.exit(1, "could not verify committed chart identity\n")


if __name__ == "__main__":
    main()
