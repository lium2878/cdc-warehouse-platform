import os
import shutil
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from scripts import smoke_hdfs_publish_recovery as recovery


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/smoke_hdfs_publish_recovery.py"


class HdfsPublishRecoveryGuardTest(unittest.TestCase):
    def test_script_exits_before_write_when_not_enabled(self):
        env = os.environ.copy()
        env.pop("RUN_HDFS_RECOVERY", None)
        completed = subprocess.run(
            [sys.executable, str(SCRIPT)],
            cwd=ROOT, env=env, capture_output=True, text=True,
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("RUN_HDFS_RECOVERY=1", completed.stderr + completed.stdout)

    def test_worker_exits_before_write_when_not_enabled(self):
        env = os.environ.copy()
        env.pop("RUN_HDFS_RECOVERY", None)
        completed = subprocess.run(
            [sys.executable, str(SCRIPT), "--worker-merge", "2026-07-02"],
            cwd=ROOT, env=env, capture_output=True, text=True,
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("RUN_HDFS_RECOVERY=1", completed.stderr + completed.stdout)


class HdfsPublishRecoverySentinelTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

        def delete(path, recursive):
            if recursive:
                shutil.rmtree(path)
            else:
                path.unlink()
            return True

        fs = Mock(exists=Path.exists, delete=delete)
        fs.mkdirs.side_effect = lambda path: path.mkdir() is None
        mocks = patch.multiple(
            recovery, TEST_ROOT=str(self.root),
            fs_for=Mock(return_value=(fs, Path)),
            write_text=lambda fs, jpath, path, text: Path(path).write_text(text),
            read_text=lambda fs, jpath, path: Path(path).read_text(),
        )
        mocks.start()
        self.addCleanup(mocks.stop)
        self.lake, self.token = recovery.create_run_dir(None)
        self.sentinel = Path(recovery.sentinel_path(self.token))

    def test_cleanup_preserves_other_runs(self):
        other = Path(recovery.sentinel_path("a" * 32))
        other.write_text("keep")
        recovery.create_sentinel(None, self.token)
        recovery.cleanup_run(None, self.lake, self.token)
        self.assertFalse(Path(self.lake).exists())
        self.assertEqual(self.sentinel.read_text(), self.token)
        recovery.finish_sentinel(None, self.token)
        self.assertFalse(self.sentinel.exists())
        self.assertEqual(other.read_text(), "keep")

    def test_cleanup_refuses_root_and_foreign_owner(self):
        with self.assertRaises(SystemExit):
            recovery.cleanup_run(None, str(self.root), self.token)
        (Path(self.lake) / recovery.OWNER_FILE).write_text("foreign")
        with self.assertRaises(SystemExit):
            recovery.cleanup_run(None, self.lake, self.token)
        self.assertTrue(Path(self.lake).exists())

    def test_missing_or_changed_sentinel_fails_closed(self):
        with self.assertRaises(SystemExit):
            recovery.finish_sentinel(None, self.token)
        self.sentinel.write_text("foreign")
        with self.assertRaises(SystemExit):
            recovery.finish_sentinel(None, self.token)
        self.assertEqual(self.sentinel.read_text(), "foreign")

    def test_invalid_token_cannot_select_another_path(self):
        with self.assertRaises(SystemExit):
            recovery.finish_sentinel(None, "../sentinel")


@unittest.skipUnless(os.getenv("RUN_HDFS_RECOVERY") == "1", "requires Docker HDFS and PySpark")
class HdfsPublishRecoveryTest(unittest.TestCase):
    def test_sigkill_recovery_matches_baseline(self):
        completed = subprocess.run(
            [sys.executable, str(SCRIPT)],
            cwd=ROOT,
        )
        self.assertEqual(completed.returncode, 0)


if __name__ == "__main__":
    unittest.main()
