# State audit

Date: 2026-12-15

## Status

The Week 1 implementation and protocol v2 Stop-and-Wait migration are present. The repository is substantially behind the handoff's claimed Week 2 starting point: the virtual-time loop, in-memory transport, and simulation helper for Task 2.2 are absent. There are no emulator, congestion-control, FEC, or experiment-harness modules yet.

## Baseline checks

- Environment: Windows, Python 3.12.0rc3, in the existing `.venv`.
- Editable install: `python -m pip install -e .` succeeded. Dev requirements were already installed.
- Tests: `python -m pytest -q` — **61 passed** in 230.86 seconds. UDP loopback requires execution with local socket access; it stalled in the restricted sandbox and passed when rerun with approval outside it.
- Ruff: `ruff check .` — clean.
- Mypy: `mypy src` — clean (23 source files). Running strict mypy over tests too reports 12 existing test annotation/protocol errors across five files; these do not affect source typing.
- Pytest emits a `pytest-asyncio` deprecation warning because the fixture loop scope is not explicitly set.

## Claims and protocol checks

- Week 1 packet codec, handwritten CRC-32, UDP endpoint/drop filter, Stop-and-Wait transfer, CLI, test-file generator, and baseline experiment are present. The 61-test suite passes.
- Protocol v2 header fields, 1024-byte payload cap, packet CRC, and SACK helpers match the handoff. Stop-and-Wait treats ACK sequence as the next expected chunk and waits until it advances past the sent sequence.
- The receiver validates chunk sequence/length, writes by offset, checks SHA-256, picks an available destination name, and handles repeat HELLO/FIN packets.
- Task 2.2 is **not present**: `emulator/virtual_loop.py`, `transport/memory.py`, and `tests/helpers/sim.py` are missing. Therefore its virtual-time behavior and Windows selector-loop requirement cannot be verified yet.
- Tasks 2.3–2.8 and 3.1–3.6 remain unimplemented. No real TCP or FEC claims/data are present.

## Gaps and risks

- Stop-and-Wait uses fixed `RTO` and retry limits; adaptive RTO/Karn handling is not implemented.
- The CLI only exposes `--arq saw`; sender API metadata recognizes `gbn` and `sr`, but the receiver declines anything other than Stop-and-Wait with no FEC.
- No virtual-time/simulation path exists, so deterministic emulator experiments cannot begin before Task 2.2/2.3 infrastructure is added.
- The checked-out interpreter is a Python 3.12 release candidate rather than a stable release; results should be repeated on stable Python 3.11+.

## Working-tree note

`sample.bin` was already untracked when this audit began and was left untouched.
