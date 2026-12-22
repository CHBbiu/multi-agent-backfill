"""A fake agent CLI the executor can launch on any OS: an executable script, or a .cmd shim on Windows (like npm installs)."""
import os
import sys
from pathlib import Path


def fake_cli(path, source):
    path = Path(path)
    if os.name != "nt":
        path.write_text(source, encoding="utf-8")
        path.chmod(0o700)
        return str(path)
    script = path.with_suffix(".py")
    script.write_text(source, encoding="utf-8")
    shim = path.with_suffix(".cmd")
    # cmd reads the shim using its console code page. Expand the Unicode path from the environment.
    os.environ["APB_TEST_PYTHON"] = sys.executable
    shim.write_text(f'@"%APB_TEST_PYTHON%" "%~dp0{script.name}" %*\r\n', encoding="ascii")
    return str(shim)
