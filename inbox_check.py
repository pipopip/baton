"""UserPromptSubmit entry point: ``python -S inbox_check.py <claude|codex>`` with the hook payload on stdin.

Runs ``hook.py`` and then exits 0 whatever it did (an exception, a syntax error, a missing file, any exit code,
exit code 2 included). In Claude Code a UserPromptSubmit hook that exits 2 erases the user's prompt, and the
hook only records context size and delivers follower results; it must never be able to do that.
This is what the ``exit /b 0`` of ``inbox_check.cmd`` does on Windows; off Windows no shell is involved.
"""
import os
import runpy
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def run() -> int:
    try:
        runpy.run_path(os.path.join(HERE, "hook.py"), run_name="__main__")
    except BaseException:  # noqa: BLE001 - SystemExit included: the exit code of hook.py is not ours to pass on
        pass
    return 0


if __name__ == "__main__":
    run()
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:  # noqa: BLE001
            pass
    os._exit(0)
