"""Recoverable local/HDFS directory swaps. Requires a single writer per table."""
import os
import re
import signal
from datetime import date


def _kill_at(point):
    # Acceptance tests set CDC_PUBLISH_KILL_AT to SIGKILL this process at one protocol point.
    if os.environ.get("CDC_PUBLISH_KILL_AT") == point:
        os.kill(os.getpid(), signal.SIGKILL)


def _rename(fs, src, dst):
    if fs.exists(dst) or not fs.rename(src, dst):
        raise IOError(f"cannot rename {src} to {dst}")


def _remove(fs, path):
    if "_committed_" in str(path):
        _kill_at("during_cleanup")
    if fs.exists(path) and not fs.delete(path, True):
        raise IOError(f"cannot remove {path}")


def _rollback(fs, path, base, pending):
    # Old directories are the undo log. A marker records a previously absent
    # partition. Restoring consumes its backup, so rollback itself can restart.
    for item in fs.listStatus(pending):
        entry = item.getPath()
        kind, _, dt = entry.getName().partition("_")
        if kind not in ("old", "new") or date.fromisoformat(dt).isoformat() != dt:
            raise IOError(f"invalid pending entry: {entry}")
        target = path(f"{base}/dt={dt}")
        _remove(fs, target)
        if kind == "old":
            _rename(fs, entry, target)
        _kill_at("during_recovery")
    _remove(fs, pending)


def recover(fs, path, base, table):
    root = path(base)
    if not fs.exists(root):
        # Full snapshot replacement also uses a two-rename swap.
        backups = [s.getPath() for s in fs.globStatus(path(f"{root.getParent()}/_previous_{table}_*")) or []
                   if re.fullmatch(rf"_previous_{table}_[a-f0-9]{{32}}", s.getPath().getName())]
        if len(backups) > 1:
            raise IOError(f"ambiguous snapshot backups: {base}")
        if not backups:
            return
        _rename(fs, backups[0], root)

    pending, cleanup, legacy = [], [], {}
    for item in fs.listStatus(root):
        entry = item.getPath()
        name = entry.getName()
        if re.fullmatch(r"_pending_[0-9]+", name):
            pending.append(entry)
        elif re.fullmatch(r"_committed_[0-9]+|_stage_\d{4}-\d{2}-\d{2}_\d+", name):
            cleanup.append(entry)
        elif name.startswith("_previous_"):
            match = re.fullmatch(r"_previous_(\d{4}-\d{2}-\d{2})_\d+", name)
            if not match or match[1] in legacy:
                raise IOError(f"ambiguous legacy backup: {entry}")
            legacy[match[1]] = entry
    if len(pending) > 1 or (pending and legacy):
        raise IOError(f"multiple interrupted publications in {base}")
    for entry in pending:
        _rollback(fs, path, base, entry)
    for dt, backup in legacy.items():
        target = path(f"{base}/dt={dt}")
        if not fs.exists(target):
            _rename(fs, backup, target)
    for entry in cleanup:
        _remove(fs, entry)


def publish(fs, path, base, run_id, entries):
    pending = path(f"{base}/_pending_{run_id}")
    committed = path(f"{base}/_committed_{run_id}")
    if not fs.mkdirs(pending):
        raise IOError(f"cannot create {pending}")
    _kill_at("after_pending")
    try:
        for index, (dt, stage) in enumerate(entries):
            target = path(f"{base}/dt={dt}")
            if fs.exists(target):
                _rename(fs, target, path(f"{pending}/old_{dt}"))
            elif not fs.mkdirs(path(f"{pending}/new_{dt}")):
                raise IOError(f"cannot mark new partition {target}")
            _rename(fs, stage, target)
            if index == 0 and len(entries) > 1:
                _kill_at("mid_swap")
        # This rename is the commit point. Never roll back after it succeeds.
        _rename(fs, pending, committed)
        _kill_at("after_committed")
    except Exception:
        if fs.exists(pending):
            _rollback(fs, path, base, pending)
        raise
    _remove(fs, committed)
