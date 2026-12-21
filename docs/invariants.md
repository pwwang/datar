# Implicit invariants — `datar`

Scope: `datar` core name repair, global options and plugin API. Name repair is used for every DataFrame column; the uniqueness and idempotence invariants both have counterexamples.

Status legend: **proven** = step-by-step argument from cited lines (plus tests where noted); **argued-only** = argued from cited lines and/or a bounded hypothesis search, not a proof; **counterexample found** = minimized failing case saved as an `xfail` test in `tests/test_invariants.py`; **unverified** = not established.

| ID | Invariant | Location | Status | Opt-relevant | Evidence |
|----|-----------|----------|--------|--------------|----------|
| INV-1 | `repair_names(names, 'unique')` returns pairwise-distinct names | `datar/core/names.py:47-72` | counterexample found | YES — name uniqueness underpins column alignment; any caching keyed on repaired names assumes uniqueness | Argument: `_repair_names_unique` computes `neat_names` by stripping trailing `__<digits>` (54-57), duplicates/empties get `f'{neat}__{i}'` (65-66). When `neat_name` ends with `_`, the generated suffix becomes `___<i>`, which the strip regex no longer recognizes (`(?<!_)` lookbehind, 55). Minimized reproducer `['x_', 'x_', 'x___0']` → `['x___0', 'x___1', 'x___0']` (duplicate). `xfail` test `test_repair_names_unique_uniqueness`. |
| INV-2 | `repair_names(names, 'universal')` is idempotent | `datar/core/names.py:75-98` | counterexample found | No | Argument: universal sanitizes then calls `_repair_names_unique` (82-90); the second pass can strip the leading `_<digit>` the sanitizer added (54-57, 85-88). Minimized `['0']` → `['_0']` → `['__0']`; `xfail` test `test_repair_names_universal_idempotent`. |
| INV-3 | `repair_names(names, 'minimal')` returns strings, never `None`/NaN | `datar/core/names.py:42-44` | proven | No | Argument: list comprehension returns `''` for `None`/NaN and `str(name)` otherwise (44). Passing hypothesis test `test_repair_names_minimal_property` (100 examples). |
| INV-4 | `options_context(**kwargs)` restores all options on exit, including when the body raises | `datar/core/options.py:83-92` | counterexample found | YES — global options leak can change later computation/caching decisions | Argument: the context manager calls `options(**kwargs)` then `yield` with no `try/finally` (89-92); an exception skips `options(opts)`. Minimized `xfail` test `test_options_context_restores_on_exception`. |
| INV-5 | `options(name=value)` creates or sets an option (docstring: 'name-value pair to create/set an option') | `datar/core/options.py:33-80` | counterexample found | No | Argument: line 75 reads `oldval = OPTIONS[key]`, which raises `KeyError`/missing for a not-yet-registered name before `OPTIONS[key] = val` (78) can run; the separate `add_option` (106-113) is needed. Minimized `xfail` test `test_options_can_create_new_option`. |
| INV-6 | `options(name)` returns a copy for the no-arg read of all options, so mutating the result does not mutate global `OPTIONS` | `datar/core/options.py:49-51` | proven | No | Argument: `return OPTIONS.copy()` (51); `Diot.copy` returns a new Diot (diot/diot.py:573-585, though nested mutable values are shallow-shared — argued here for top-level keys). Deterministic test `test_options_read_returns_copy`. |

## Details
### INV-1
- Invariant: `repair_names(names, 'unique')` returns pairwise-distinct names
- Location: `datar/core/names.py:47-72`
- Status: **counterexample found**
- Optimization relevance: YES — name uniqueness underpins column alignment; any caching keyed on repaired names assumes uniqueness
- Evidence: Argument: `_repair_names_unique` computes `neat_names` by stripping trailing `__<digits>` (54-57), duplicates/empties get `f'{neat}__{i}'` (65-66). When `neat_name` ends with `_`, the generated suffix becomes `___<i>`, which the strip regex no longer recognizes (`(?<!_)` lookbehind, 55). Minimized reproducer `['x_', 'x_', 'x___0']` → `['x___0', 'x___1', 'x___0']` (duplicate). `xfail` test `test_repair_names_unique_uniqueness`.

### INV-2
- Invariant: `repair_names(names, 'universal')` is idempotent
- Location: `datar/core/names.py:75-98`
- Status: **counterexample found**
- Optimization relevance: No
- Evidence: Argument: universal sanitizes then calls `_repair_names_unique` (82-90); the second pass can strip the leading `_<digit>` the sanitizer added (54-57, 85-88). Minimized `['0']` → `['_0']` → `['__0']`; `xfail` test `test_repair_names_universal_idempotent`.

### INV-3
- Invariant: `repair_names(names, 'minimal')` returns strings, never `None`/NaN
- Location: `datar/core/names.py:42-44`
- Status: **proven**
- Optimization relevance: No
- Evidence: Argument: list comprehension returns `''` for `None`/NaN and `str(name)` otherwise (44). Passing hypothesis test `test_repair_names_minimal_property` (100 examples).

### INV-4
- Invariant: `options_context(**kwargs)` restores all options on exit, including when the body raises
- Location: `datar/core/options.py:83-92`
- Status: **counterexample found**
- Optimization relevance: YES — global options leak can change later computation/caching decisions
- Evidence: Argument: the context manager calls `options(**kwargs)` then `yield` with no `try/finally` (89-92); an exception skips `options(opts)`. Minimized `xfail` test `test_options_context_restores_on_exception`.

### INV-5
- Invariant: `options(name=value)` creates or sets an option (docstring: 'name-value pair to create/set an option')
- Location: `datar/core/options.py:33-80`
- Status: **counterexample found**
- Optimization relevance: No
- Evidence: Argument: line 75 reads `oldval = OPTIONS[key]`, which raises `KeyError`/missing for a not-yet-registered name before `OPTIONS[key] = val` (78) can run; the separate `add_option` (106-113) is needed. Minimized `xfail` test `test_options_can_create_new_option`.

### INV-6
- Invariant: `options(name)` returns a copy for the no-arg read of all options, so mutating the result does not mutate global `OPTIONS`
- Location: `datar/core/options.py:49-51`
- Status: **proven**
- Optimization relevance: No
- Evidence: Argument: `return OPTIONS.copy()` (51); `Diot.copy` returns a new Diot (diot/diot.py:573-585, though nested mutable values are shallow-shared — argued here for top-level keys). Deterministic test `test_options_read_returns_copy`.
