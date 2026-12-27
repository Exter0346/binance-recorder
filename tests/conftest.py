"""Fixtures. Tests written as `async def` run on virtual time (see harness.py): minutes of a recording take a moment."""
import inspect
from pathlib import Path

import pytest
from exchange import Exchange
from harness import plug_in, recording_of, run_virtual


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem):
    if not inspect.iscoroutinefunction(pyfuncitem.obj):
        return None
    run_virtual(pyfuncitem.obj(**{name: pyfuncitem.funcargs[name] for name in pyfuncitem._fixtureinfo.argnames}))
    return True


@pytest.fixture
def data(tmp_path) -> Path:
    """The data folder of a recorder, as cli.main() leaves it to the engine."""
    (tmp_path / "data" / "_state").mkdir(parents=True)
    return tmp_path / "data"


@pytest.fixture
def exchange(monkeypatch, tmp_path) -> Exchange:
    world = Exchange()
    plug_in(monkeypatch, world, tmp_path)
    return world


@pytest.fixture
def recording(exchange, data):
    """`async with recording() as rec:` is the whole recorder at work, from the choice of pairs to the last file."""
    return lambda count=3: recording_of(exchange, data, count)
