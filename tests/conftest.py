from __future__ import annotations

import io as stdio
import os
from dataclasses import dataclass, field
from typing import List, Optional

import pytest

from bravado_data import cli
from fakeserver import FakeBravado, FakeObject

DOTTED = "KXBTCD-26DEC13-T101999.99"


@dataclass
class Run:
    code: int
    out: str
    err: str
    sleeps: List[float] = field(default_factory=list)
    prompts: List[str] = field(default_factory=list)


def hourly_objects(days=("2026-12-01", "2026-12-02"), hours=("00", "01")) -> List[FakeObject]:
    objects = []
    for day in days:
        for hh in hours:
            data = os.urandom(3000) + f"{day}T{hh}".encode()
            objects.append(FakeObject(f"lake/kalshi/book_snapshots/dt={day}/hh={hh}/part-{day}-{hh}.parquet", data))
    return objects


@pytest.fixture
def fake(monkeypatch):
    with FakeBravado() as server:
        server.objects = hourly_objects()
        server.slice_objects = [FakeObject(f"delivery/q-1_{n}", os.urandom(2000)) for n in range(2)]
        monkeypatch.setenv("BRAVADO_API_KEY", server.api_key)
        monkeypatch.setenv("BRAVADO_API_SECRET", server.secret)
        monkeypatch.setenv("BRAVADO_API_URL", server.url)
        monkeypatch.delenv("BRAVADO_CREDENTIALS_FILE", raising=False)
        yield server


@pytest.fixture
def run():
    def _run(*argv: str, answer: Optional[str] = None) -> Run:
        """`answer` set: a terminal user who types it at every prompt."""
        out, err, sleeps = stdio.StringIO(), stdio.StringIO(), []
        prompts: List[str] = []
        ask = (lambda q: (prompts.append(q), answer)[1]) if answer is not None else None
        io = cli.Io(out=out, err=err, interactive=answer is not None, ask=ask)
        code = cli.main(list(argv), io=io, sleep=sleeps.append)
        result = Run(code, out.getvalue(), err.getvalue(), sleeps)
        result.prompts = prompts
        return result

    return _run
