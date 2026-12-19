# Contributing to EventGuard

Thanks for helping. Small, focused pull requests are easiest to review.

## Set up
```bash
git clone <your fork>
cd eventguard
python -m venv .venv && . .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest
```

## Ground rules
- Add or update a test for every behaviour change. A bug fix starts with a failing test.
- Keep runtime dependencies minimal; discuss in an issue before adding one.
- Use **synthetic data only** in tests, examples and issues. Never paste real customer, device or personal data.
- Keep Python 3.9+ compatible (CI runs 3.9 to 3.12 on Linux and Windows).

## Good first issues
Look for the `good first issue` label. If you are unsure whether an idea fits, open an issue first.

## Reporting bugs and security problems
Bugs: use the issue template with a minimal reproduction. Security-sensitive reports: see SECURITY.md.
