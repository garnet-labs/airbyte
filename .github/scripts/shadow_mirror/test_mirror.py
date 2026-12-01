import base64
import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
from unittest.mock import Mock, call, patch

from mirror import (
    API,
    BASE,
    FORK,
    PILOT_PRS,
    SOURCE,
    UTC,
    WORKFLOW,
    APIError,
    Mirror,
    main,
    mirror_revision,
    replay_target,
    scrub_title,
)


CONNECTOR = "source-pardot"
MANIFEST = f"airbyte-integrations/connectors/{CONNECTOR}/unit_tests/pyproject.toml"
LOCK = MANIFEST.replace("pyproject.toml", "poetry.lock")
WRAPPER = "gradle/wrapper/gradle-wrapper.properties"
BOT = {"login": "dependabot[bot]", "type": "Bot"}


class EligibilityTest(unittest.TestCase):
    def test_only_covered_files_for_one_job_and_connector(self):
        for paths, target in (
            ([MANIFEST, LOCK], ("poetry", CONNECTOR)),
            ([WRAPPER, "gradlew", "gradle/wrapper/gradle-wrapper.jar"], ("gradle", "")),
            ([], None),
            (["build.gradle"], None),
            (["uv.lock"], None),
            ([MANIFEST, ".github/workflows/untrusted.yml"], None),
            ([MANIFEST, WRAPPER], None),
            ([MANIFEST, LOCK.replace(CONNECTOR, "source-datadog")], None),
            ([MANIFEST.replace("/unit_tests", "")], None),
        ):
            with self.subTest(paths=paths):
                self.assertEqual(
                    replay_target([{"filename": path} for path in paths]), target
                )
        self.assertIsNone(
            replay_target(
                [{"filename": MANIFEST, "previous_filename": "pyproject.toml"}]
            )
        )

    def test_same_repo_and_matching_revision_required(self):
        for suffix in ("gradle/93997-r2", "poetry/93997-r2/source-pardot"):
            pr = {
                "base": {"repo": {"full_name": FORK}, "ref": f"shadow/base/{suffix}"},
                "head": {"repo": {"full_name": FORK}, "ref": f"shadow/pr/{suffix}"},
            }
            self.assertEqual(mirror_revision(pr, 93997), 2)
            self.assertIsNone(mirror_revision(pr, 93998))
            pr["base"]["ref"] = pr["base"]["ref"].replace("-r2", "")
            self.assertIsNone(mirror_revision(pr, 93997))
            pr["base"]["ref"] = f"shadow/base/{suffix}"
            pr["head"]["repo"]["full_name"] = SOURCE
            self.assertIsNone(mirror_revision(pr, 93997))

    def test_title_cannot_backlink_or_skip_ci(self):
        self.assertEqual(
            scrub_title(
                f"Bump pytest [skip  ci] {SOURCE}#123 @user https://github.com/{SOURCE}/pull/123"
            ),
            "Bump pytest",
        )

    def test_no_upstream_or_dry_run_writes(self):
        with self.assertRaisesRegex(ValueError, "live writes to the mirror"):
            API("unused", False).call(SOURCE, "pulls", "POST", {})
        with self.assertRaisesRegex(ValueError, "live writes to the mirror"):
            API("unused", True).write("pulls", {})


class ReplayTest(unittest.TestCase):
    def setUp(self):
        self.api = Mock(dry_run=False)
        self.api.pages.return_value = []
        self.mirror = Mirror(self.api)
        self.api.reset_mock()
        self.base = "a" * 40
        self.merge_base = "b" * 40
        self.head = "c" * 40
        self.pr = {
            "state": "open",
            "title": "Bump pytest",
            "changed_files": 1,
            "user": BOT,
            "base": {"sha": self.base, "ref": BASE},
            "head": {"sha": self.head},
        }

    def test_only_open_or_recently_merged_dependency_bots_into_master(self):
        self.mirror.merge_cutoff = datetime(2026, 11, 17, 12, tzinfo=UTC)
        self.assertTrue(self.mirror.source_in_scope(self.pr))
        self.assertTrue(
            self.mirror.source_in_scope(
                {**self.pr, "state": "closed", "merged_at": "2026-11-17T12:00:00Z"}
            )
        )
        for changes in (
            {"user": {"login": BOT["login"], "type": "User"}},
            {"user": {"login": "unknown[bot]", "type": "Bot"}},
            {"base": {"ref": "other"}},
            {"state": "closed"},
            {"state": "closed", "merged_at": "2026-11-17T11:59:59Z"},
        ):
            with self.subTest(changes=changes):
                self.api.call.return_value = {**self.pr, **changes}
                self.assertEqual(self.mirror.sync(93982)["status"], "skipped")
        self.api.pages.assert_not_called()
        self.api.write.assert_not_called()

    def test_replay_records_original_head_and_merge_base_without_comments(self):
        for number, filename, ref in (
            (93982, LOCK, "poetry/93982/source-pardot"),
            (93997, WRAPPER, "gradle/93997"),
        ):
            with self.subTest(number=number):
                self.api.reset_mock()
                self.mirror.workflow = None
                workflow = base64.b64encode(b"trusted workflow").decode()
                self.api.pages.return_value = [{"filename": filename}]
                self.api.call.side_effect = [
                    self.pr,
                    self.pr,
                    {"merge_base_commit": {"sha": self.merge_base}},
                    {"content": workflow},
                    APIError("GET", "base", 404, "missing ref"),
                    {"workflow_runs": [{"id": 1}]},
                    APIError("GET", "head", 404, "missing ref"),
                ]
                self.api.write.side_effect = [
                    {"sha": "baseline"},
                    {},
                    {"sha": "head"},
                    {},
                    {"number": 2, "html_url": "mirror URL"},
                ]
                with patch.object(
                    self.mirror, "tree", side_effect=["base-tree", "head-tree"]
                ) as tree:
                    self.assertEqual(self.mirror.sync(number)["status"], "created")
                self.assertEqual(
                    tree.call_args_list, [call(self.merge_base), call(self.head)]
                )
                self.assertIn(
                    call(FORK, f"contents/.github/workflows/{WORKFLOW}?ref=master"),
                    self.api.call.call_args_list,
                )
                self.assertEqual(self.api.write.call_count, 5)
                baseline, base_ref, head, head_ref, pr = self.api.write.call_args_list
                self.assertEqual(baseline.args[1]["parents"], [])
                self.assertEqual(head.args[1]["parents"], ["baseline"])
                self.assertEqual(
                    base_ref.args[1]["ref"], f"refs/heads/shadow/base/{ref}"
                )
                self.assertEqual(head_ref.args[1]["ref"], f"refs/heads/shadow/pr/{ref}")
                self.assertEqual(pr.args[0], "pulls")
                self.assertEqual(pr.args[1]["base"], f"shadow/base/{ref}")
                self.assertEqual(pr.args[1]["head"], f"shadow/pr/{ref}")

    def test_incomplete_listing_or_moved_head_prevents_writes(self):
        self.api.call.side_effect = [self.pr, self.pr]
        self.assertEqual(self.mirror.sync(93982)["status"], "incomplete file list")
        self.api.pages.return_value = [{"filename": LOCK}]
        self.api.call.side_effect = [self.pr, {**self.pr, "head": {"sha": "d" * 40}}]
        self.assertEqual(
            self.mirror.sync(93982)["status"], "source changed during discovery"
        )
        self.api.write.assert_not_called()

    def test_dry_run_uses_merge_base_but_never_writes(self):
        self.api.dry_run = True
        self.api.call.side_effect = [
            self.pr,
            self.pr,
            {"merge_base_commit": {"sha": self.merge_base}},
        ]
        self.api.pages.return_value = [{"filename": LOCK}]
        self.assertEqual(
            self.mirror.sync(93982),
            {
                "status": "dry-run",
                "upstream_base": self.merge_base,
                "upstream_head": self.head,
                "job": "poetry",
                "connector": CONNECTOR,
                "files": [LOCK],
            },
        )
        self.api.write.assert_not_called()

    def test_replaced_tree_has_only_trusted_recorder_in_workflows(self):
        self.mirror.workflow = "trusted workflow"
        self.api.call.side_effect = [
            {"tree": {"sha": "original-root"}},
            {"tree": [{"path": ".github", "type": "tree", "sha": "original-github"}]},
        ]
        self.api.write.side_effect = [
            {"sha": "workflows"},
            {"sha": "github"},
            {"sha": "root"},
        ]
        self.assertEqual(self.mirror.tree(self.merge_base), "root")
        self.assertEqual(
            self.api.write.call_args_list,
            [
                call(
                    "git/trees",
                    {
                        "tree": [
                            {
                                "path": WORKFLOW,
                                "mode": "100644",
                                "type": "blob",
                                "content": "trusted workflow",
                            }
                        ]
                    },
                ),
                call(
                    "git/trees",
                    {
                        "tree": [
                            {
                                "path": "workflows",
                                "mode": "040000",
                                "type": "tree",
                                "sha": "workflows",
                            }
                        ],
                        "base_tree": "original-github",
                    },
                ),
                call(
                    "git/trees",
                    {
                        "base_tree": "original-root",
                        "tree": [
                            {
                                "path": ".github",
                                "mode": "040000",
                                "type": "tree",
                                "sha": "github",
                            }
                        ],
                    },
                ),
            ],
        )

    def test_baseline_dispatch_fallback_targets_the_same_ref(self):
        self.api.call.side_effect = [{"workflow_runs": []}] * 6 + [
            {"workflow_runs": [{"id": 1}]}
        ]
        ref = "shadow/base/gradle/93997"
        with patch("mirror.time.sleep"):
            self.assertTrue(self.mirror.baseline_started(ref, "baseline"))
        self.api.write.assert_called_once_with(
            f"actions/workflows/{WORKFLOW}/dispatches", {"ref": ref}
        )


class CommandTest(unittest.TestCase):
    def test_batch_defaults_to_four_candidates_and_deduplicates_overrides(self):
        for args, expected in (
            ([], PILOT_PRS),
            (["--pr", "1", "--pr", "1", "--pr", "2"], (1, 2)),
        ):
            with (
                self.subTest(args=args),
                patch("sys.argv", ["mirror.py", "sync", "--dry-run", *args]),
                patch.dict("os.environ", {"GH_TOKEN": "unused"}, clear=True),
                patch("mirror.Mirror") as mirror,
                redirect_stdout(io.StringIO()),
            ):
                mirror.return_value.sync.return_value = {"status": "dry-run"}
                self.assertEqual(main(), 0)
                self.assertEqual(
                    mirror.return_value.sync.call_args_list, [call(n) for n in expected]
                )

    def test_oversize_batch_or_missing_live_token_is_rejected_before_api_call(self):
        oversized = [item for n in range(1, 6) for item in ("--pr", str(n))]
        for args in ([], ["--dry-run", *oversized], ["--dry-run", "--pr", "0"]):
            with (
                self.subTest(args=args),
                patch("sys.argv", ["mirror.py", "sync", *args]),
                patch.dict("os.environ", {"GH_TOKEN": "unused"}, clear=True),
                patch("mirror.API") as api,
                redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                main()
            api.assert_not_called()


if __name__ == "__main__":
    unittest.main()
