# datar property tests

General property-based regression tests encoding invariants restored by datar's
historical fixes: exports/aliases, options contracts, name repair, verb env
fallback, piping, backend context managers, dataset lookup, and API signatures.

Run from the repository root:

```bash
/home/pwwang/github/datar/.venv/bin/python -m pytest tests/property -p no:cacheprovider -o addopts="" -q
```

Tests use pytest + Hypothesis with `settings(max_examples=50, deadline=None,
database=None)`. They are offline, deterministic, and use only `tmp_path`.
