# agent-bus — agent instructions

Standalone pillar of Harness Mesh. Follow [CONSTITUTION.md](CONSTITUTION.md) (mirrored from the umbrella repo; do not edit it here), then read [README.md](README.md).

- Python 3.12+ standard library only. Hexagonal layers: `domain` -> `ports` -> `services` -> `adapters/` -> thin `cli`.
- Per-pillar invariant settings live in `[tool.invariants]` in `pyproject.toml`. Autonomous cells must not raise ratchets or widen skip allowlists without human approval.
- No PII, secrets, or private host paths anywhere.

```bash
python3 scripts/check_invariants.py                       # full gate (static checks + tests, zero unallowlisted skips)
PYTHONPATH=src python3 -m unittest discover -s tests      # tests only
```
