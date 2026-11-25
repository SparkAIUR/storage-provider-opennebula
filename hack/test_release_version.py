import contextlib
import io
import os
import sys
import unittest
from unittest.mock import patch

import guard_candidate_publication as guard
from release_version import parse_release_tag


CANONICAL = "v0.6.0-rc.1.one.7.4.2"
MALFORMED = (
    "0.6.0-rc.1.one.7.4.2",
    "v0.6-rc.1",
    "v0.6.0-rc",
    "v0.6.0-rc.0",
    "v0.6.0-rc.01",
    "v0.6.0-rc1",
    "v0.6.0-rc.1.one",
    "v0.6.0-rc.1.one.7.4",
    "v0.6.0-rc.1.one.7.4.02",
    "v0.6.0-rc.1.one.7.4.2.1",
    "v0.6.0-rc.1.one.7.4.x",
    "v0.6.0-rc.1.one.7.5.0",
    "v0.6.0-rc.1.one.8.0.0",
    "v0.6.0-rc.1.on.7.4.2",
    "v0.6.0-rc.1-one.7.4.2",
    "v0.6.0-rc.1.one.7.4.2\n",
    "v0.6.0-rc.١",
    "v0.6.0.one.7.4.2",
    "v0.6.0-one.7.4.2",
    "v0.6.0+one.7.4.2",
    None,
)


class ReleaseTagTest(unittest.TestCase):
    def test_canonical_candidate_embeds_exact_opennebula_patch(self):
        release = parse_release_tag(CANONICAL)
        self.assertEqual(
            (release.tag, release.stable_version, release.rc, release.target),
            (CANONICAL, "0.6.0", 1, "7.4.2"),
        )
        self.assertFalse(release.stable)
        self.assertEqual(release.base_version, "0.6.0-rc.1")

    def test_legacy_candidate_and_stable_carry_no_target(self):
        legacy = parse_release_tag("v0.6.0-rc.4")
        self.assertEqual((legacy.rc, legacy.target, legacy.base_version), (4, None, "0.6.0-rc.4"))
        self.assertFalse(legacy.stable)
        stable = parse_release_tag("v0.6.0")
        self.assertEqual((stable.rc, stable.target, stable.base_version), (None, None, "0.6.0"))
        self.assertTrue(stable.stable)

    def test_malformed_tags_are_rejected(self):
        for tag in MALFORMED:
            with self.subTest(tag=tag):
                with self.assertRaisesRegex(ValueError, "expected a canonical CSI release tag"):
                    parse_release_tag(tag)


class GuardTagTest(unittest.TestCase):
    def run_guard(self, *argv):
        """Drive the real guard entry point against structured absence; return requested URLs."""

        def fetch(url, headers=None):
            if url == "https://api.github.com/repos/fixture/repo":
                return 200, {}, b'{"full_name": "fixture/repo"}'
            return 404, {}, b""

        environment = {
            "GH_TOKEN": "fixture",
            "GITHUB_REPOSITORY": "fixture/repo",
            "GITHUB_ACTOR": "fixture",
        }
        with patch("guard_candidate_publication.fetch", side_effect=fetch) as calls, \
                patch.dict(os.environ, environment), \
                patch.object(sys, "argv", ["guard", *argv]), \
                contextlib.redirect_stdout(io.StringIO()):
            try:
                guard.main()
            finally:
                self.requested = [call.args[0] for call in calls.call_args_list]
        return self.requested

    def test_candidate_guard_accepts_canonical_and_legacy_tags(self):
        for tag in (CANONICAL, "v0.6.0-rc.4"):
            with self.subTest(tag=tag):
                self.assertEqual(self.run_guard("--tag", tag), [
                    "https://api.github.com/repos/fixture/repo",
                    f"https://api.github.com/repos/fixture/repo/releases/tags/{tag}",
                    f"https://ghcr.io/v2/sparkaiur/opennebula-csi/manifests/{tag}",
                    f"https://registry-1.docker.io/v2/nudevco/opennebula-csi/manifests/{tag}",
                ])

    def test_candidate_guard_rejects_stable_and_malformed_tags_before_any_request(self):
        for tag in ("v0.6.0", *(tag for tag in MALFORMED if tag is not None)):
            with self.subTest(tag=tag):
                with self.assertRaises(ValueError):
                    self.run_guard("--tag", tag)
                self.assertEqual(self.requested, [])

    def test_candidate_guard_refuses_alias_of_archived_rc4(self):
        alias = "v0.6.0-rc.4.one.7.4.0"
        self.assertEqual(parse_release_tag(alias).target, "7.4.0")
        with self.assertRaisesRegex(ValueError, "reserved discovery reference"):
            self.run_guard("--tag", alias)
        self.assertEqual(self.requested, [])

    def test_stable_guard_stays_strict(self):
        self.assertIn(
            "https://api.github.com/repos/fixture/repo/releases/tags/v0.6.0",
            self.run_guard("--stable", "--tag", "v0.6.0"),
        )
        for tag in (CANONICAL, "v0.6.0-rc.4", "v0.6.0.one.7.4.2", "v0.6.0-one.7.4.2", "v0.6"):
            with self.subTest(tag=tag):
                with self.assertRaises(ValueError):
                    self.run_guard("--stable", "--tag", tag)
                self.assertEqual(self.requested, [])


if __name__ == "__main__":
    unittest.main()
