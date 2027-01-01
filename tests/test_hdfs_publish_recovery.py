import os
import subprocess
import sys
import unittest
from pathlib import Path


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
