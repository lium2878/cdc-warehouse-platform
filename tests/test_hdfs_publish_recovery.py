import importlib.util
import os
import subprocess
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/smoke_hdfs_publish_recovery.py"
SPEC = importlib.util.spec_from_file_location("smoke_hdfs_publish_recovery", SCRIPT)
recovery = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(recovery)

OTHER_TOKEN = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"


class FakePath:
    def __init__(self, path, fs):
        self.path = str(path)
        self.fs = fs

    def __str__(self):
        return self.path

    def getFileSystem(self, _conf):
        return self.fs


class FakeOut:
    def __init__(self, fs, path):
        self.fs = fs
        self.path = path
        self.chunks = []

    def writeBytes(self, text):
        self.chunks.append(str(text))

    def close(self):
        self.fs.files[self.path] = "".join(self.chunks)
        self.fs._ensure_parents(self.path)


class FakeIn:
    def __init__(self, text):
        self.lines = str(text).split("\n")
        self.index = 0

    def readLine(self):
        if self.index >= len(self.lines):
            return None
        line = self.lines[self.index]
        self.index += 1
        if line == "" and self.index >= len(self.lines):
            return None
        return line

    def close(self):
        return None


class FakeFS:
    def __init__(self):
        self.dirs = set()
        self.files = {}

    def _norm(self, path):
        return str(path).rstrip("/") or "/"

    def _ensure_parents(self, path):
        current = self._norm(path)
        while current and current != "/":
            parent = current.rsplit("/", 1)[0] or "/"
            if parent != current:
                self.dirs.add(parent)
            if parent == current:
                break
            current = parent

    def exists(self, path):
        target = self._norm(path)
        if target in self.files or target in self.dirs:
            return True
        prefix = target + "/"
        return any(item.startswith(prefix) for item in self.files) or any(
            item.startswith(prefix) for item in self.dirs
        )

    def mkdirs(self, path):
        target = self._norm(path)
        self.dirs.add(target)
        self._ensure_parents(target)
        return True

    def create(self, path, _overwrite):
        target = self._norm(path)
        self._ensure_parents(target)
        return FakeOut(self, target)

    def open(self, path):
        target = self._norm(path)
        if target not in self.files:
            raise FileNotFoundError(target)
        return FakeIn(self.files[target])

    def delete(self, path, recursive):
        target = self._norm(path)
        if target in self.files:
            del self.files[target]
            return True
        children = [
            item for item in list(self.files) + list(self.dirs)
            if item == target or item.startswith(target + "/")
        ]
        if not children:
            return False
        if not recursive and any(item != target for item in children):
            return False
        for item in children:
            self.files.pop(item, None)
            self.dirs.discard(item)
        return True


class FakeSpark:
    def __init__(self, fs):
        self.fs = fs
        path_type = lambda value: FakePath(value, fs)
        hadoop_fs = type("fs", (), {"Path": path_type})
        hadoop = type("hadoop", (), {"fs": hadoop_fs})
        apache = type("apache", (), {"hadoop": hadoop})
        org = type("org", (), {"apache": apache})
        self._jvm = type("jvm", (), {"org": org})
        self._jsc = type("jsc", (), {"hadoopConfiguration": staticmethod(lambda: None)})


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
        self.fs = FakeFS()
        self.spark = FakeSpark(self.fs)
        self.fs.mkdirs(recovery.TEST_ROOT)

    def _write_leftover(self, token=OTHER_TOKEN, content=None):
        path = recovery.sentinel_path(token)
        recovery.write_text(self.fs, lambda value: FakePath(value, self.fs), path, content or token)
        return path

    def test_sentinel_path_is_unique_per_run(self):
        first = recovery.sentinel_path("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        second = recovery.sentinel_path("cccccccccccccccccccccccccccccccc")
        self.assertNotEqual(first, second)
        self.assertTrue(first.startswith(recovery.TEST_ROOT + "/" + recovery.SENTINEL_PREFIX))
        self.assertIn("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", first)
        self.assertNotEqual(first, recovery.TEST_ROOT + "/sentinel")

    def test_cleanup_keeps_this_run_sentinel_and_leftover_from_another_run(self):
        leftover = self._write_leftover()
        lake, token = recovery.create_run_dir(self.spark)
        sentinel, content = recovery.create_sentinel(self.spark, token)
        self.assertEqual(content, token)
        self.assertEqual(sentinel, recovery.sentinel_path(token))
        self.assertTrue(self.fs.exists(sentinel))
        self.assertEqual(recovery.read_text(self.fs, lambda value: FakePath(value, self.fs), sentinel), token)

        recovery.cleanup_run(self.spark, lake, token)

        self.assertFalse(self.fs.exists(lake))
        self.assertTrue(self.fs.exists(recovery.TEST_ROOT))
        recovery.assert_sentinel_unchanged(self.spark, sentinel, token, content)
        self.assertTrue(self.fs.exists(leftover))
        self.assertEqual(
            recovery.read_text(self.fs, lambda value: FakePath(value, self.fs), leftover),
            OTHER_TOKEN,
        )

        recovery.finish_sentinel(self.spark, sentinel, token, content)
        self.assertFalse(self.fs.exists(sentinel))
        self.assertTrue(self.fs.exists(leftover))
        self.assertEqual(
            recovery.read_text(self.fs, lambda value: FakePath(value, self.fs), leftover),
            OTHER_TOKEN,
        )

    def test_cleanup_refuses_to_delete_the_test_root(self):
        leftover = self._write_leftover()
        with self.assertRaises(SystemExit):
            recovery.cleanup_run(self.spark, recovery.TEST_ROOT, OTHER_TOKEN)
        self.assertTrue(self.fs.exists(recovery.TEST_ROOT))
        self.assertTrue(self.fs.exists(leftover))

    def test_remove_sentinel_refuses_another_runs_file(self):
        leftover = self._write_leftover()
        lake, token = recovery.create_run_dir(self.spark)
        sentinel, content = recovery.create_sentinel(self.spark, token)
        with self.assertRaises(SystemExit):
            recovery.remove_own_sentinel(self.spark, leftover, token)
        self.assertTrue(self.fs.exists(leftover))
        self.assertTrue(self.fs.exists(sentinel))
        recovery.cleanup_run(self.spark, lake, token)
        recovery.finish_sentinel(self.spark, sentinel, token, content)
        self.assertTrue(self.fs.exists(leftover))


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
