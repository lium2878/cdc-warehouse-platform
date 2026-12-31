import os
import subprocess
import sys
import unittest
from pathlib import Path


@unittest.skipUnless(os.getenv("RUN_HDFS_RECOVERY") == "1", "requires Docker HDFS and PySpark")
class HdfsPublishRecoveryTest(unittest.TestCase):
    def test_sigkill_recovery_matches_baseline(self):
        root = Path(__file__).resolve().parents[1]
        completed = subprocess.run(
            [sys.executable, str(root / "scripts/smoke_hdfs_publish_recovery.py")],
            cwd=root,
        )
        self.assertEqual(completed.returncode, 0)


if __name__ == "__main__":
    unittest.main()
