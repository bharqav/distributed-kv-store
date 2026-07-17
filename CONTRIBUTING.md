# Contributing to DKVS

Thank you for your interest in contributing. DKVS is a learning-oriented systems project,
and contributions that improve clarity, correctness, and engineering quality are especially welcome.

---

## Getting Started

### Prerequisites

- Python 3.11 or 3.12
- `git`
- Docker + Docker Compose (for integration tests and local cluster demos)

### Development Setup

```bash
git clone https://github.com/bharqav/distributed-kv-store.git
cd distributed-kv-store
pip install -e ".[dev]"
```

### Run Tests

```bash
make test                  # unit tests only
make test-integration      # includes chaos failover (spawns subprocesses)
make lint                  # ruff check + format check
```

---

## Contribution Guidelines

### What We Welcome

- **Bug fixes** — correctness issues, race conditions, edge cases in Raft or storage
- **Test improvements** — more coverage, better failure scenario tests
- **Documentation** — clarifications, typo fixes, improved explanations
- **Minor refactors** — improving clarity without changing behaviour
- **Performance** — measurable improvements with benchmark evidence

### What We Avoid

- **Feature additions** that add complexity without proportional value
- **Premature optimisations** without benchmark evidence
- **Dependencies** — the project intentionally uses zero runtime dependencies
- **Commented-out code** or TODOs without linked issues

---

## Code Style

We use `ruff` for linting and formatting. Run before submitting:

```bash
make lint
make format
```

Key conventions:
- **Line length**: 100 characters
- **Docstrings**: NumPy-style for modules, Google-style for functions
- **Type hints**: required on all public functions
- **No magic numbers** — use named constants with explanatory comments
- **Comments explain WHY**, not what the code does

---

## Pull Request Process

1. **Fork** the repository and create a feature branch
2. **Write tests** for any new behaviour
3. **Ensure all checks pass**: `make ci`
4. **Open a PR** against `main` with the PR template filled in
5. **Respond to review feedback** — we aim for one review cycle

---

## Commit Messages

Use [Conventional Commits](https://www.conventionalcommits.org/):

```
feat: add log compaction after snapshot
fix: correct prev_log_term check in handle_append_entries
docs: clarify HLC causal ordering in consensus.md
test: add tombstone resurrection test to test_storage.py
refactor: extract _replicate_write from put/delete
```

---

## Reporting Issues

Use the GitHub issue templates:
- **Bug**: reproducible incorrect behaviour
- **Feature**: well-reasoned capability request with tradeoffs

---

## License

By contributing, you agree your contributions will be licensed under the [MIT License](LICENSE).
