import os
import sys
from pathlib import Path
from typing import AsyncGenerator, cast

import psutil
import pytest
from kimina_client import CommandResponse, Snippet

from server.repl import Repl
from server.settings import settings


@pytest.fixture
async def repl() -> AsyncGenerator[Repl, None]:
    repl_instance = await Repl.create("", 1, 8192)
    yield repl_instance
    await repl_instance.close()


@pytest.mark.asyncio
async def test_start(repl: Repl) -> None:
    assert repl.proc is None

    await repl.start()

    assert repl.proc is not None


@pytest.mark.asyncio
async def test_create_close_multiple() -> None:
    for _ in range(3):
        repl = await Repl.create("", 1, 8192)

        await repl.start()
        assert repl.proc is not None
        pid = repl.proc.pid
        assert pid is not None

        # Run a simple command
        response = await repl.send_timeout(
            Snippet(id="test", code="def f := 2"), timeout=10
        )

        assert response.error is None

        # Close the REPL
        await repl.close()

        # Verify the process has terminated
        assert not psutil.pid_exists(pid)


# @pytest.mark.asyncio
# @pytest.mark.skip
# async def test_del_calls_close(repl: Repl) -> None:
#     await repl.start()

#     assert repl.proc is not None
#     pid = repl.proc.pid

#     # Verify the process is running
#     assert psutil.pid_exists(pid)

#     # Delete the repl instance
#     del repl

#     # Give it 1 second to terminate
#     await asyncio.sleep(10)

#     # Verify the process has terminated
#     assert not psutil.pid_exists(pid), "Process did not terminate after __del__"


# Stands in for the Lean REPL: answers one command with a single 200,000 character line.
_LONG_LINE_REPL = """\
import json, sys

sys.stdin.readline()
message = {"severity": "info", "pos": {"line": 1, "column": 0}, "data": "a" * 200_000}
print(json.dumps({"env": 0, "messages": [message]}), end="\\n\\n", flush=True)
"""


@pytest.mark.asyncio
async def test_reply_line_over_64_kib(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = tmp_path / "repl"
    fake.write_text(f"#!{sys.executable}\n{_LONG_LINE_REPL}")
    fake.chmod(0o755)
    monkeypatch.setattr(settings, "repl_path", fake)
    monkeypatch.setattr(settings, "project_dir", tmp_path)

    repl = await Repl.create("", 1, 8192, monitor=False, exec_env=dict(os.environ))
    try:
        await repl.start()
        response = await repl.send_timeout(
            Snippet(id="long", code="#eval 1"), timeout=30
        )
    finally:
        await repl.close()

    messages = cast(CommandResponse, response.response).get("messages")
    assert messages
    assert len(messages[0]["data"]) == 200_000
