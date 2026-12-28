"""Cross-process exclusion and crash release for the workflow writer lock."""
import multiprocessing

import pytest

from video_pipeline.platform.writer_lock import WriterBusy, writer_lock


def _hold_lock(path, ready):
    with writer_lock(path):
        ready.set()
        # Parent terminates us to simulate a process dying while writing.
        ready.wait(60)
        import time
        time.sleep(60)


def test_writer_excludes_other_process_and_recovers_after_death(tmp_path):
    path = tmp_path / "writer.lock"
    ctx = multiprocessing.get_context("spawn")
    ready = ctx.Event()
    child = ctx.Process(target=_hold_lock, args=(path, ready))
    child.start()
    try:
        assert ready.wait(10), "child did not acquire lock"
        with pytest.raises(WriterBusy):
            with writer_lock(path, timeout=0.1):
                pass
    finally:
        child.terminate()
        child.join(10)
    assert not child.is_alive()
    with writer_lock(path, timeout=1):
        assert path.exists()
