# New bugs found in current code

1. `options_context` does not restore options when the body raises.
   - Location: `datar/core/options.py` (`options_context` has no `try/finally`).
   - Reproducer:
     ```python
     from datar import options, options_context, get_option
     before = get_option("allow_conflict_names")
     try:
         with options_context(allow_conflict_names=not before):
             raise RuntimeError("boom")
     except RuntimeError:
         pass
     assert get_option("allow_conflict_names") == before  # AssertionError
     ```
   - Expected: restored to `before`. Actual: the temporary value remains set.

2. `with_backend` context managers do not restore the previous backend when the
   body raises (`DatarOperator.with_backend`, `CollectionFunction.with_backend`,
   and `array_ufunc.with_backend` all lack `try/finally`).
   - Locations: `datar/core/operator.py`, `datar/core/utils.py`, `datar/apis/misc.py`.
   - Reproducer:
     ```python
     from datar.core.operator import DatarOperator
     old = DatarOperator.backend
     try:
         with DatarOperator.with_backend("probe"):
             raise RuntimeError("boom")
     except RuntimeError:
         pass
     assert DatarOperator.backend == old  # AssertionError: remains "probe"
     ```
   - Expected: previous backend restored. Actual: backend stays changed.
