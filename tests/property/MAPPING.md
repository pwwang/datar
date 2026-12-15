# Property-test mapping for datar

- Repo: `datar`
- Branch: `property-tests` (base: `origin/master`)
- Run command: `/home/pwwang/github/datar/.venv/bin/python -m pytest tests/property -p no:cacheprovider -o addopts="" -q`
- Test count: 29

## Per-test invariants

### `tests/property/test_invariants.py::test_datar_all_declaration_matches_exports`

- **Invariant:** datar.__all__ exactly declares the public top-level API and `from datar import *` exports precisely those names.
- **Primary fix:** `107e6c4b3d223be32bb7de03b8d477679c4d6aab` - fix: correct __all__ declaration in __init__.py (2026-04-15)
- **Pre-fix buggy behaviour the test should expose:** Before the fix datar/__init__.py had no __all__, so `from datar import *` exported different names than the intended public API.
- **Related commits:** `107e6c4b3d223be32bb7de03b8d477679c4d6aab`

### `tests/property/test_invariants.py::test_nan_constant_is_shared_na`

- **Invariant:** base.NA and base.NaN refer to the same NaN constant and the scalar constants keep their Python identities and values.
- **Primary fix:** `add586582dec1a94c41bbb54d46018b2e368efd4` - fix: correct NaN assignment and improve error message in c_ function (2026-05-06)
- **Pre-fix buggy behaviour the test should expose:** Before the fix NaN and NA were two distinct float("nan") objects, so `NaN is NA` was false.
- **Related commits:** `add586582dec1a94c41bbb54d46018b2e368efd4`

### `tests/property/test_invariants.py::test_c_error_message_reports_args_tuple`

- **Invariant:** Calling base.c_ without a backend reports the variadic arguments as a tuple in NotImplementedByCurrentBackendError regardless of arity.
- **Primary fix:** `add586582dec1a94c41bbb54d46018b2e368efd4` - fix: correct NaN assignment and improve error message in c_ function (2026-05-06)
- **Pre-fix buggy behaviour the test should expose:** Before the fix c_ unpacked *args into the error constructor, making the reported data type depend on argument count/content and omitting it for zero arguments.
- **Related commits:** `add586582dec1a94c41bbb54d46018b2e368efd4`

### `tests/property/test_invariants.py::test_verb_ast_fallback_env_precedence`

- **Invariant:** get_verb_ast_fallback resolves per-verb env var over global DATAR_VERB_AST_FALLBACK, normalizes verb names, and ignores empty values.
- **Primary fix:** `9b46e00323228a50ef0269be5a81940193b549a7` - Add environment variables to control verb AST fallback behavior (#219) (2025-11-05)
- **Pre-fix buggy behaviour the test should expose:** Before the feature datar.core.verb_env did not exist, so no environment-variable AST fallback precedence or verb-name normalization was available.
- **Related commits:** `9b46e00323228a50ef0269be5a81940193b549a7`

### `tests/property/test_invariants.py::test_pipe_matches_direct_call_and_does_not_mutate`

- **Invariant:** data >> pipe(func, *args, **kwargs) equals func(data, *args, **kwargs) without mutating the input.
- **Primary fix:** `bf9f830f25c5ed5b023cb63a5a22269e80467a41` - Add generic pipe() function to datar for applying custom functions in piping workflows (#212) (2025-10-15)
- **Pre-fix buggy behaviour the test should expose:** Before the feature datar.misc.pipe did not exist, so generic pipe application through a callable was unavailable.
- **Related commits:** `bf9f830f25c5ed5b023cb63a5a22269e80467a41`

### `tests/property/test_invariants.py::test_pipe_chaining_is_composition`

- **Invariant:** Chained pipe calls compose like nested function application.
- **Primary fix:** `bf9f830f25c5ed5b023cb63a5a22269e80467a41` - Add generic pipe() function to datar for applying custom functions in piping workflows (#212) (2025-10-15)
- **Pre-fix buggy behaviour the test should expose:** Before the feature datar.misc.pipe did not exist for composing arbitrary callables in piping workflows.
- **Related commits:** `bf9f830f25c5ed5b023cb63a5a22269e80467a41`

### `tests/property/test_invariants.py::test_reframe_api_surface`

- **Invariant:** dplyr.reframe is exported consistently from datar.dplyr and datar.all and behaves as a dplyr stub verb.
- **Primary fix:** `688f3aed8694615fcc841706edfb842f3c8955ce` - feat: add dplyr.reframe (#210) (2025-07-30)
- **Pre-fix buggy behaviour the test should expose:** Before the feature dplyr.reframe was missing from both datar.dplyr and datar.all.
- **Related commits:** `688f3aed8694615fcc841706edfb842f3c8955ce`

### `tests/property/test_invariants.py::test_dplyr_1_1_3_exports`

- **Invariant:** dplyr 1.1.3 verbs are exported consistently from datar.dplyr and datar.all and are callable.
- **Primary fix:** `4cb40390811ee44f3d03040480fd1a25021e2f80` - 🍱 Support dplyr up to 1.1.3 (#189) (2023-10-05)
- **Pre-fix buggy behaviour the test should expose:** Before the update pick, symdiff, consecutive_id, case_match and cross_join were not part of the dplyr API.
- **Related commits:** `4cb40390811ee44f3d03040480fd1a25021e2f80`

### `tests/property/test_invariants.py::test_rows_verbs_accept_backend_kwargs`

- **Invariant:** dplyr rows_* verbs expose (x, y, ...) signatures with by defaulting to None and forward backend-specific keyword arguments through **kwargs.
- **Primary fix:** `5fe28998607dd961062ab877bdacd022018100b3` - 👽️ Align rows_*() verbs to align with dplyr 1.1.3 (#188) (2023-09-13)
- **Pre-fix buggy behaviour the test should expose:** Before the alignment rows_* verbs explicitly declared copy/in_place arguments instead of forwarding backend-specific **kwargs.
- **Related commits:** `5fe28998607dd961062ab877bdacd022018100b3`

### `tests/property/test_invariants.py::test_allow_conflict_names_option_and_exports`

- **Invariant:** allow_conflict_names defaults false, excludes conflict names from module __all__ while exposing underscore-suffixed variants, and is context-restorable.
- **Primary fix:** `82eb12fc5397cac9be25c2e5d87964bdff877397` - 💥 Change the option for conflict names (#184) (2023-08-10)
- **Pre-fix buggy behaviour the test should expose:** Before the option change the option was import_names_conflict with warn/silent modes rather than allow_conflict_names.
- **Related commits:** `82eb12fc5397cac9be25c2e5d87964bdff877397`

### `tests/property/test_invariants.py::test_misc_module_and_hook_consistency`

- **Invariant:** misc/pipe APIs live under the misc module and misc_api hook (no legacy other API) and datar.misc.pipe equals datar.all.pipe.
- **Primary fix:** `f04c67d9605c87952aa1e64b20a0fc8c8ce4fa9a` - 0.11.0 (#163) (2022-12-15)
- **Pre-fix buggy behaviour the test should expose:** Before the rename the API module/hook lived under the legacy `other` naming rather than `misc`.
- **Related commits:** `f04c67d9605c87952aa1e64b20a0fc8c8ce4fa9a`

### `tests/property/test_invariants.py::test_backend_context_managers_restore`

- **Invariant:** with_backend context managers on DatarOperator, base.c and array_ufunc restore the previous backend after nested use.
- **Primary fix:** `326c00b95d596742417c234a26209a58adc13bb4` - 0.10.3 (#160) (2022-12-09)
- **Pre-fix buggy behaviour the test should expose:** Before the feature DatarOperator, c and array_ufunc did not provide with_backend context managers.
- **Related commits:** `326c00b95d596742417c234a26209a58adc13bb4`

### `tests/property/test_invariants.py::test_all_import_has_no_warnings_or_duplicate_exports`

- **Invariant:** Reloading datar.all emits no warnings, exports duplicate-free names that resolve, and covers the public non-conflict APIs of component modules.
- **Primary fix:** `296ff8bf69d81fa49cb52f511b44ea1ad7e6e1e0` - 0.10.2 (#159) (2022-12-07)
- **Pre-fix buggy behaviour the test should expose:** Before the fix importing from datar.all could emit a false warning and collide conflict names instead of collecting non-conflict exports cleanly.
- **Related commits:** `296ff8bf69d81fa49cb52f511b44ea1ad7e6e1e0`

### `tests/property/test_invariants.py::test_config_file_sets_default_options`

- **Invariant:** A .datar.toml file in the working directory overrides default datar options at import time, and its absence keeps defaults.
- **Primary fix:** `0814390dc43979b2bd26aba8f97886c8907c6bbb` - 🔖 0.8.0 (#110) (2022-04-12)
- **Pre-fix buggy behaviour the test should expose:** Before the fix datar.core.options did not read option files, so a working-directory .datar.toml had no effect.
- **Related commits:** `0814390dc43979b2bd26aba8f97886c8907c6bbb`

### `tests/property/test_invariants.py::test_options_return_contract_and_context`

- **Invariant:** options() returns copies, _return controls returning previous values, and options_context restores prior values.
- **Primary fix:** `a03f1c0ca0de1270059178e59cea151a51a6e7aa` - 🔖 0.7.0 (#97) (2022-03-23)
- **Pre-fix buggy behaviour the test should expose:** Before the change options() had no _return argument and always returned the selected options mapping.
- **Related commits:** `a03f1c0ca0de1270059178e59cea151a51a6e7aa`

### `tests/property/test_invariants.py::test_get_versions_basic_contract`

- **Invariant:** get_versions(prnt=False) returns a mapping with required dependency keys matching package versions; prnt=True prints aligned rows and returns None.
- **Primary fix:** `8a3128e869de86c068ea5a13352139d881b66297` - 0.4.2 (#44) (2021-08-02)
- **Pre-fix buggy behaviour the test should expose:** Before the rename the package exposed datar_versions() instead of get_versions().
- **Related commits:** `8a3128e869de86c068ea5a13352139d881b66297`

### `tests/property/test_invariants.py::test_get_versions_includes_registered_plugin_versions`

- **Invariant:** get_versions merges version mappings contributed by enabled plugins while retaining core keys.
- **Primary fix:** `305a6e665f5ce34ac998557a21969b41b11ae957` - 0.11.1 (#164) (2022-12-15)
- **Pre-fix buggy behaviour the test should expose:** Before the fix get_versions() did not merge plugin-provided versions into its result.
- **Related commits:** `305a6e665f5ce34ac998557a21969b41b11ae957`

### `tests/property/test_invariants.py::test_dataset_lookup_case_insensitive`

- **Invariant:** Dataset attribute lookup is case-insensitive, resolves canonical lowercase dataset names in errors, and descr_datasets reflects the registry.
- **Primary fix:** `a5697fb29668de0bae659cf33eb4f4d3d9ee7483` - 0.4.3 (#46) (2021-08-08)
- **Pre-fix buggy behaviour the test should expose:** Before the fix dataset attribute lookup did not normalize names to lowercase for case-insensitive resolution.
- **Related commits:** `a5697fb29668de0bae659cf33eb4f4d3d9ee7483`

### `tests/property/test_invariants.py::test_check_unique_handles_non_string_names`

- **Invariant:** check_unique accepts hashable non-string names without type errors and still rejects duplicates.
- **Primary fix:** `ba7cf586b63de7b60f875bae8e41451d8dc57ac5` - Docs fixing (#16) (2021-06-21)
- **Pre-fix buggy behaviour the test should expose:** Before the fix check_unique ran a regular expression directly on names, raising TypeError for non-string names such as integers.
- **Related commits:** `ba7cf586b63de7b60f875bae8e41451d8dc57ac5`

### `tests/property/test_invariants.py::test_check_unique_single_underscore_suffix`

- **Invariant:** check_unique accepts a single underscore followed by digits in names but rejects double-underscore digit or blank suffixes.
- **Primary fix:** `84f449870acf7f677750cc9512c406781a814985` - 0.2.0 (#15) (2021-06-21)
- **Pre-fix buggy behaviour the test should expose:** Before the fix check_unique rejected single-underscore digit suffixes such as a_1 because the regex allowed one or two underscores.
- **Related commits:** `84f449870acf7f677750cc9512c406781a814985`

### `tests/property/test_invariants.py::test_calendar_alphabet_constants_complete`

- **Invariant:** letters, LETTERS, month_abb and month_name are complete aligned 26/12-element string constants without truncation.
- **Primary fix:** `4a73b09d0862118d5ddc3e1175ea465a74d56320` - 🔖 0.8.1 (#113) (2022-04-18)
- **Pre-fix buggy behaviour the test should expose:** Before the fix month_abb and month_name used a single-character dtype, truncating every entry to its first character.
- **Related commits:** `4a73b09d0862118d5ddc3e1175ea465a74d56320`, `7357907430b2fa782ceed954bbe83447a05e382c`

### `tests/property/test_invariants.py::test_trimws_exported`

- **Invariant:** base.trimws is exported from datar.base and datar.all with identical callables.
- **Primary fix:** `ce8f2f39525958efcb8091a22154e7ebadcfae44` - 0.5.1 (#59) (2021-09-16)
- **Pre-fix buggy behaviour the test should expose:** Before the fix trimws was not importable from datar.base and datar.all.
- **Related commits:** `ce8f2f39525958efcb8091a22154e7ebadcfae44`

### `tests/property/test_invariants.py::test_make_names_exported`

- **Invariant:** base.make_names is exported from datar.base and datar.all with names and unique parameters.
- **Primary fix:** `4052194f968ed247a7eb2bac2c8fb85edf783018` - 0.4.4 (#49) (2021-08-16)
- **Pre-fix buggy behaviour the test should expose:** Before the feature make_names was not present in the base API exports.
- **Related commits:** `4052194f968ed247a7eb2bac2c8fb85edf783018`

### `tests/property/test_invariants.py::test_paste_exported_and_registered`

- **Invariant:** base.paste and base.paste0 are exported consistently with documented sep and collapse parameters.
- **Primary fix:** `aaac106e41fc302ff5fed02077b865ab9d74ca69` - 0.2.2 (#19) (2021-06-24)
- **Pre-fix buggy behaviour the test should expose:** Before the fix paste was not registered/exported consistently in the base API.
- **Related commits:** `aaac106e41fc302ff5fed02077b865ab9d74ca69`

### `tests/property/test_invariants.py::test_which_and_vector_functions_exported`

- **Invariant:** which, which_min, which_max, cov, var and max_ are exported consistently from datar.base and datar.all.
- **Primary fix:** `85a5ef576c59df3ad89cb7a24c27f1d25acbd81e` - 0.1.1 (#13) (2021-06-15)
- **Pre-fix buggy behaviour the test should expose:** Before the release these base helper functions were missing or not exported from the base API.
- **Related commits:** `85a5ef576c59df3ad89cb7a24c27f1d25acbd81e`

### `tests/property/test_invariants.py::test_forcats_surface_exported`

- **Invariant:** forcats public functions are callable and re-exported identically by datar.all.
- **Primary fix:** `abdb098835a7f5ff29036474ae7c5e18257e5b58` - 0.5.0 (#52) (2021-09-02)
- **Pre-fix buggy behaviour the test should expose:** Before the change the forcats module/public functions were not available and re-exported through datar.all.
- **Related commits:** `abdb098835a7f5ff29036474ae7c5e18257e5b58`

### `tests/property/test_invariants.py::test_tidyr_core_verbs_exported`

- **Invariant:** Core tidyr reshaping and cleaning verbs are callable and re-exported identically by datar.all.
- **Primary fix:** `69c2add020ea1b27f7c7ebff4bb133bd1fb1c3f3` - 0.0.7 (#10) (2021-06-07)
- **Pre-fix buggy behaviour the test should expose:** Before the release tidyr verbs such as chop, unchop, pack, unpack, nest, unnest, expand, complete, fill and replace_na did not exist.
- **Related commits:** `69c2add020ea1b27f7c7ebff4bb133bd1fb1c3f3`

### `tests/property/test_invariants.py::test_pivot_longer_signature_no_typo`

- **Invariant:** pivot_longer signature exposes names_dtypes and values_dtypes without duplicated-s typos.
- **Primary fix:** `1e018fd9c2c13c53f3e3d38734ca568a240c1859` - 🔖 0.7.2 (#106) (2022-04-07)
- **Pre-fix buggy behaviour the test should expose:** Before the fix pivot_longer parameter names were typoed as names_dtypess and values_dtypess.
- **Related commits:** `1e018fd9c2c13c53f3e3d38734ca568a240c1859`

### `tests/property/test_invariants.py::test_drop_na_signature_renamed_how`

- **Invariant:** drop_na does not expose a bare how parameter and uses an underscore-suffixed/underscore-prefixed how argument defaulting to any.
- **Primary fix:** `9e7128782e0e47b517480ef775cc7448d229f51a` - 0.3.0 (#22) (2021-07-01)
- **Pre-fix buggy behaviour the test should expose:** Before the API rename drop_na exposed the bare argument name how, colliding with base/conflict naming conventions.
- **Related commits:** `9e7128782e0e47b517480ef775cc7448d229f51a`

## Per-commit mapping

| SHA | Date | Module | Subject | Test / reason |
| --- | --- | --- | --- | --- |
| `66d426e4bc6570b155b43ae4aa7d21609b745ca6` | 2026-09-02 | `-` | Respect nav titles for Tutorial notebooks in mkdocs (#227) | docs only (mkdocs navigation configuration) |
| `247f4be124a811d79db4a0f6ffbcc8da708fef51` | 2026-09-01 | `-` | Fix invalid MkDocs tutorial navigation indentation (#226) | docs only (mkdocs tutorial navigation indentation) |
| `b4874c01e33765aa0be8b9f0d46ee318d73d4efc` | 2026-09-02 | `-` | A more streamlined and comprehensive tutorial for the repo (#225) | docs only (tutorial notebooks and data fixtures) |
| `add586582dec1a94c41bbb54d46018b2e368efd4` | 2026-05-06 | `datar/apis/base.py` | fix: correct NaN assignment and improve error message in c_ function | tests/property/test_invariants.py::test_nan_constant_is_shared_na |
| `107e6c4b3d223be32bb7de03b8d477679c4d6aab` | 2026-04-15 | `datar/__init__.py` | fix: correct __all__ declaration in __init__.py | tests/property/test_invariants.py::test_datar_all_declaration_matches_exports |
| `b79da19b4f6ef9942233051e5c099a5d75808252` | 2026-02-07 | `-` | docs: update outdated notebook for filter (#223) | docs only (filter notebook update) |
| `9b46e00323228a50ef0269be5a81940193b549a7` | 2025-11-05 | `datar/apis/dplyr.py` | Add environment variables to control verb AST fallback behavior (#219) | tests/property/test_invariants.py::test_verb_ast_fallback_env_precedence |
| `5a506edb4265e00e46835d27fab3786b18a4677a` | 2025-10-15 | `-` | test: fix missing reframe from tests | tests only (missing reframe test import fix) |
| `bf9f830f25c5ed5b023cb63a5a22269e80467a41` | 2025-10-15 | `datar/misc.py` | Add generic pipe() function to datar for applying custom functions in piping workflows (#212) | tests/property/test_invariants.py::test_pipe_matches_direct_call_and_does_not_mutate |
| `d93b292e474eb93b8db6dda4a1ec9c848eec163c` | 2025-07-30 | `-` | docs: fix reference map links | docs only (reference map links) |
| `688f3aed8694615fcc841706edfb842f3c8955ce` | 2025-07-30 | `datar/apis/dplyr.py` | feat: add dplyr.reframe (#210) | tests/property/test_invariants.py::test_reframe_api_surface |
| `5a13838039ae1293c0939bf81b3740f7083265f1` | 2024-01-23 | `-` | docs: fix typo in data.md | docs only (typo in data.md) |
| `d2e4a41592443e0f673aa8f62f0d05e200cacc4c` | 2023-12-29 | `-` | Fix typo (#197) | docs only (README typo) |
| `4cb40390811ee44f3d03040480fd1a25021e2f80` | 2023-10-05 | `datar/apis/dplyr.py` | 🍱 Support dplyr up to 1.1.3 (#189) | tests/property/test_invariants.py::test_dplyr_1_1_3_exports |
| `5fe28998607dd961062ab877bdacd022018100b3` | 2023-09-13 | `datar/apis/dplyr.py` | 👽️ Align rows_*() verbs to align with dplyr 1.1.3 (#188) | tests/property/test_invariants.py::test_rows_verbs_accept_backend_kwargs |
| `82eb12fc5397cac9be25c2e5d87964bdff877397` | 2023-08-10 | `datar/all.py` | 💥 Change the option for conflict names (#184) | tests/property/test_invariants.py::test_allow_conflict_names_option_and_exports |
| `6472d8c1c0378b285f546caa83348f60d44ba2a9` | 2023-06-26 | `datar/__init__.py` | 🔖 0.12.2 (#181) | release/version metadata and coverage pragma only - no runtime behaviour change |
| `2a601fbd2af4a5a12d42bcfce9c5db3da5171425` | 2023-04-13 | `datar/__init__.py` | 0.12.1 (#179) | release/version metadata only (datar/__init__.py) |
| `89fc2433763f92f917173986826bbb821c5245f8` | 2023-04-12 | `datar/__init__.py` | 0.12.0 (#178) | release/version bump and storms dataset metadata/data refresh only - no API behaviour change |
| `e1d844d8bb3257885aa8799f6be4c630aa2302b5` | 2023-03-28 | `-` | Added import f to plotnine on README.md (#177) | docs only (README plotnine import example) |
| `9573e49faf8ee231e56ed34d01675cd5c79d9ec7` | 2023-03-06 | `datar/__init__.py` | 0.11.2 (#174) | typing/return annotation only - no runtime behaviour change |
| `305a6e665f5ce34ac998557a21969b41b11ae957` | 2022-12-15 | `datar/__init__.py` | 0.11.1 (#164) | tests/property/test_invariants.py::test_get_versions_includes_registered_plugin_versions |
| `f04c67d9605c87952aa1e64b20a0fc8c8ce4fa9a` | 2022-12-15 | `datar/__init__.py` | 0.11.0 (#163) | tests/property/test_invariants.py::test_misc_module_and_hook_consistency |
| `326c00b95d596742417c234a26209a58adc13bb4` | 2022-12-09 | `datar/__init__.py` | 0.10.3 (#160) | tests/property/test_invariants.py::test_backend_context_managers_restore |
| `296ff8bf69d81fa49cb52f511b44ea1ad7e6e1e0` | 2022-12-07 | `datar/__init__.py` | 0.10.2 (#159) | tests/property/test_invariants.py::test_all_import_has_no_warnings_or_duplicate_exports |
| `18330681f42fe6117f314dcc229cd828f2852667` | 2022-12-04 | `datar/__init__.py` | 0.10.1 (#158) | dependency upgrade (simplug) and version metadata only - no isolated runtime invariant |
| `1c342ee027a37e640262142b4fcd03b035ab3a9b` | 2022-10-13 | `-` | Fix CI | CI configuration only |
| `6b1d9cc3d5eb5fbf766df9267af3dbef17d01562` | 2022-10-13 | `datar/dplyr/group_data.py` | [0.9.1] Fix tests | test-focused correction in historical datar.dplyr.group_data module; dplyr implementations moved to external backend plugin |
| `c0c4b6341af30572998682d18a45b92203bca4c4` | 2022-09-13 | `datar/__init__.py` | 0.9.0 (#143) | pandas-backend implementations (weighted_mean, broadcast, groupby) moved to external backend plugin; current package exposes backend-dispatched stubs |
| `cd2595b4b4c25828ce00e3a064524101a4e8f050` | 2022-08-25 | `datar/__init__.py` | 🔖 0.8.6 (#134) | pandas-backend fixes (weighted_mean on grouped data, distinct) in removed datar modules; now external backend plugin |
| `4f9c2a3476ddb23f47c9fe48f5cd5bb9e612981e` | 2022-05-23 | `datar/__init__.py` | 🔖 0.8.5 (#125) | pandas-backend join fix (columns missing after mapping join) in removed datar.dplyr.join; now external backend plugin |
| `4f282c755b95361e1aba66427980a513cd6b6eb3` | 2022-05-14 | `datar/__init__.py` | 0.8.4 (#120) | optional-dependency error message changes in removed base bessel/string/funs modules; backend moved to external plugin |
| `ba50a00149000f4048a3e07cf5710468e7122cbf` | 2022-05-12 | `datar/__init__.py` | 0.8.3 (#119) | dependency and version upgrades (pipda, thon-simpleconf) only - no runtime invariant in current package |
| `4e1e0cd769daa227d8ed8b4d12fa951e95fde124` | 2022-05-10 | `datar/__init__.py` | 0.8.2 (#118) | pandas-backend fixes (base.match, glimpse) in removed modules plus config-loader swap to simpleconf; no isolated current runtime behaviour |
| `4a73b09d0862118d5ddc3e1175ea465a74d56320` | 2022-04-18 | `datar/__init__.py` | 🔖 0.8.1 (#113) | tests/property/test_invariants.py::test_calendar_alphabet_constants_complete |
| `0814390dc43979b2bd26aba8f97886c8907c6bbb` | 2022-04-12 | `datar/__init__.py` | 🔖 0.8.0 (#110) | tests/property/test_invariants.py::test_config_file_sets_default_options |
| `1e018fd9c2c13c53f3e3d38734ca568a240c1859` | 2022-04-07 | `datar/__init__.py` | 🔖 0.7.2 (#106) | tests/property/test_invariants.py::test_pivot_longer_signature_no_typo |
| `befe8b813689a57f02d80bb0739c452e43805ff4` | 2022-03-28 | `datar/__init__.py` | 0.7.1 (#101) | pandas-backend SettingWithCopyWarning fix in removed datar.tidyr.pivot_wider; now external backend plugin |
| `15b39bee128f912c00c31296219f9dbf934e8dfb` | 2022-03-28 | `-` | One more very small syntax fix (#100) | docs only (README syntax fix) |
| `7f3005ae83259afd63de82623c10bc5af5082e1e` | 2022-03-28 | `-` | Small typo fix (#99) | docs only (README typo fix) |
| `a03f1c0ca0de1270059178e59cea151a51a6e7aa` | 2022-03-23 | `datar/__init__.py` | 🔖 0.7.0 (#97) | tests/property/test_invariants.py::test_options_return_contract_and_context |
| `7357907430b2fa782ceed954bbe83447a05e382c` | 2022-03-23 | `datar/__init__.py` | 🔖 0.6.4 (#95) | tests/property/test_invariants.py::test_calendar_alphabet_constants_complete |
| `e67e8e0afe2ade3c3a1bc927465383114b2eae03` | 2022-03-15 | `datar/base/string.py` | 🩹 Make `base.ntile()` labels 1-based (#92) | pandas-backend rank/string fixes (ntile labels, grouped paste) in removed modules; now external backend plugin |
| `4db4f0a2cbad57f6932ee54c9963af46fc3a4d63` | 2022-03-15 | `datar/__init__.py` | 0.6.3 (#91) | pandas-backend grouped-data fixes (diff, rep, c, forcats, operators) in removed modules; now external backend plugin |
| `4d8d3d555de4cdcdad6f8bf89531440e0e72f826` | 2022-03-12 | `datar/__init__.py` | 🔖 0.6.2 (#88) | pandas-backend operator/rename/relocate fixes in removed modules; now external backend plugin |
| `ac7cf21b7ef4ffd35771db3c18930d1b951ef6fc` | 2022-03-09 | `datar/__init__.py` | 0.6.1 (#84) | pandas-backend rep/TibbleGrouped fix in removed modules; now external backend plugin |
| `27faeba65812449372284388cb72339bc694f884` | 2022-03-06 | `datar/__init__.py` | 0.6.0 (#83) | large backend refactor (group_by, mutate, summarise, broadcast) replaced by pipda/backend plugin architecture; no current runtime invariant |
| `d033de0ab53c9b640beb0d2314df005c06f26c33` | 2022-02-03 | `datar/base/arithmetic.py` | 👽️ Fix for pandas 1.4 | pandas 1.4 compatibility changes in removed backend modules; backend now external plugin |
| `bdd66348ec52f661ce71d275f7319077794e3753` | 2022-02-03 | `datar/base/verbs.py` | Hotfix for types registered for `base.proportions` (#77) | type-registration hotfix for base.proportions in old pandas backend; current base.proportions is a backend-dispatched stub |
| `6cde49d9e2a22d9fa0347ff937a23bd38c0e882a` | 2021-12-27 | `datar/__init__.py` | 🐛 Fix #71: semi_join returns duplicated rows (#75) | pandas-backend semi_join duplicate-row fix in removed datar.dplyr.join; now external backend plugin |
| `0c1af48e6f1ddb509e9839d1e9345b4744f02674` | 2021-10-20 | `datar/__init__.py` | 0.5.4 (#70) | pandas-backend filter/slice group_data fixes in removed modules; now external backend plugin |
| `4e2b5db026ad35918954576badef9951928c0cb1` | 2021-10-04 | `datar/__init__.py` | 0.5.3 (#66) | pandas-backend arrange/join fixes in removed modules; now external backend plugin |
| `73c58da4685da63e80a972efee067d7bcf633ca6` | 2021-09-21 | `datar/__init__.py` | 0.5.2 (#61) | release metadata, dataset metadata and logging/lint changes only - no isolated current runtime invariant |
| `ce8f2f39525958efcb8091a22154e7ebadcfae44` | 2021-09-16 | `datar/__init__.py` | 0.5.1 (#59) | tests/property/test_invariants.py::test_trimws_exported |
| `a73bddd624e2467928045c3038b343cf0487f005` | 2021-09-03 | `datar/base/table.py` | Add docs for forcats (#53) | forcats backend/grouped-data fixes in removed modules; current package only carries API registration and docs |
| `abdb098835a7f5ff29036474ae7c5e18257e5b58` | 2021-09-02 | `datar/__init__.py` | 0.5.0 (#52) | tests/property/test_invariants.py::test_forcats_surface_exported |
| `4052194f968ed247a7eb2bac2c8fb85edf783018` | 2021-08-16 | `datar/__init__.py` | 0.4.4 (#49) | tests/property/test_invariants.py::test_make_names_exported |
| `a5697fb29668de0bae659cf33eb4f4d3d9ee7483` | 2021-08-08 | `datar/__init__.py` | 0.4.3 (#46) | tests/property/test_invariants.py::test_dataset_lookup_case_insensitive |
| `8a3128e869de86c068ea5a13352139d881b66297` | 2021-08-02 | `datar/__init__.py` | 0.4.2 (#44) | tests/property/test_invariants.py::test_get_versions_basic_contract |
| `36cca701b00c5ce77e8e7c699f0f2f8da75f6d7a` | 2021-07-22 | `datar/__init__.py` | 0.4.1 (#43) | pandas-backend join mapping fix in removed datar.dplyr.join; now external backend plugin |
| `0d92550664bbfaa025a63cb69d77912d364733f8` | 2021-07-16 | `datar/__init__.py` | 0.4.0 (#39) | pandas-backend grouped/pivot_longer changes in removed modules; now external backend plugin |
| `c95a4b46e3c88a8283a6bdc6bff3e3d5fcbac2bd` | 2021-07-13 | `datar/__init__.py` | 0.3.2 (#34) | pandas-backend fixes and as_character argument changes in removed modules; now external backend plugin |
| `0b68a3105a52274b8e680714fe991ac2fb976297` | 2021-07-07 | `datar/__init__.py` | 0.3.1 (#24) | dependency/pipda upgrade and pandas test-compatibility updates only - no isolated runtime invariant |
| `9e7128782e0e47b517480ef775cc7448d229f51a` | 2021-07-01 | `datar/__init__.py` | 0.3.0 (#22) | tests/property/test_invariants.py::test_drop_na_signature_renamed_how |
| `72ab95713716037e9174d0be147d737cd28b7442` | 2021-06-29 | `datar/__init__.py` | 0.2.3 (#21) | pandas 1.2 compatibility and base.table fixes in removed backend modules; now external backend plugin |
| `aaac106e41fc302ff5fed02077b865ab9d74ca69` | 2021-06-24 | `datar/__init__.py` | 0.2.2 (#19) | tests/property/test_invariants.py::test_paste_exported_and_registered |
| `4a22c68d88916b176d2db34781d5c37aa2521810` | 2021-06-23 | `-` | Update docs (#18) | docs only (TODO/porting rules/mkdocs docs) |
| `35156bbc66182ab722189d90e84dc44221461cbe` | 2021-06-22 | `datar/__init__.py` | Add all reference maps (#17) | pandas-backend group_data observed-values fix in removed datar.core.grouped; now external backend plugin |
| `ba7cf586b63de7b60f875bae8e41451d8dc57ac5` | 2021-06-21 | `datar/base/__init__.py` | Docs fixing (#16) | tests/property/test_invariants.py::test_check_unique_handles_non_string_names |
| `84f449870acf7f677750cc9512c406781a814985` | 2021-06-21 | `datar/__init__.py` | 0.2.0 (#15) | tests/property/test_invariants.py::test_check_unique_single_underscore_suffix |
| `85a5ef576c59df3ad89cb7a24c27f1d25acbd81e` | 2021-06-15 | `datar/__init__.py` | 0.1.1 (#13) | tests/property/test_invariants.py::test_which_and_vector_functions_exported |
| `000f7275f5886625c4c0db3a7cd6e28b85c09818` | 2021-06-14 | `datar/__init__.py` | 0.1.0 (#11) | pandas-backend default values_fn and tibble reconstruction changes in removed modules; now external backend plugin |
| `69c2add020ea1b27f7c7ebff4bb133bd1fb1c3f3` | 2021-06-07 | `datar/__init__.py` | 0.0.7 (#10) | tests/property/test_invariants.py::test_tidyr_core_verbs_exported |
| `61b1bb01d2ccb652d5a9807372389b192b3c49a6` | 2021-05-25 | `datar/dplyr/tidyselect.py` | Fix testing coverage for dplyr | coverage/test-only adjustment in historical tidyselect module; no runtime behaviour change |
| `445c540b692046e7dbbc69dbefa41cde09ca5400` | 2021-05-24 | `datar/dplyr/across.py` | Fix multiple acrosses in dplyr.summarise. | pandas-backend across/summarise fix in removed modules; now external backend plugin |
| `7fa60d2ffdf7ea6fb6726739f26cf360c40a526b` | 2021-05-18 | `datar/core/collections.py` | Fix across API | pandas-backend across API fix in removed modules; now external backend plugin |
| `d25145c28f2ce0f38de3a77880a4ea43c82b2be3` | 2021-04-27 | `datar/core/exceptions.py` | Fix operator to see if mkapi works | mkapi documentation/operator introspection workaround; operator runtime now delegated to backend plugin |
| `1ffdb75950fae99e19d8d549af46b55ebc650b64` | 2021-04-27 | `datar/core/grouped.py` | Fix recode | pandas-backend recode fix in removed datar.dplyr.recode; now external backend plugin |
| `11fcee5eec12f2158b60e60683d6e9074d3557d3` | 2021-04-27 | `datar/base/verbs.py` | Fix linting | typing/lint/style only - no runtime change |
| `e49c582583ed0f6e37e26d4e97e27a3c72f296d7` | 2021-04-26 | `datar/core/__init__.py` | FIx coverage for dplyr | coverage/test-only changes in historical dplyr modules; no runtime behaviour change |
| `a610297295797546b81f516c12fe2a869b42ef00` | 2021-04-16 | `datar/base/__init__.py` | FIx notebooks | notebook/example-driven internal API fixes in removed modules; no current runtime invariant |
| `ddc749c605178b5d850945b978dad5efe8c30615` | 2021-04-16 | `datar/core/defaults.py` | Fix setNames | pandas-backend setNames/grouped rename/select fixes in removed modules; now external backend plugin |
| `f7b234fdabf601fae13c65ce2edf7df2ae3a7f7b` | 2021-04-16 | `datar/datar/__init__.py` | Fix setNames | setNames fixes in removed datar/stats/utils modules; modules removed/superseded |
| `77c3d71cf9b42d49fa3bfc7c5dd1c77dc2458233` | 2021-04-16 | `datar/dplyr/arrange.py` | Fix rowwise | pandas-backend rowwise fixes in removed dplyr modules; now external backend plugin |
| `a5f90ef000cdc1947fd7b74b5b8e4a13e80bcfb8` | 2021-04-16 | `datar/dplyr/__init__.py` | Fix rename | pandas-backend rename fix in removed dplyr modules; now external backend plugin |
| `274823bdd06cb99f86d3f293445ad45816e62341` | 2021-04-15 | `datar/core/grouped.py` | Fix bind | pandas-backend bind fix in removed dplyr modules; now external backend plugin |
| `ee074b94a961c8254f6a36c371331e6665a2cd49` | 2021-04-15 | `datar/dplyr/__init__.py` | Fix rank | pandas-backend rank fix in removed dplyr modules; now external backend plugin |
| `7fbebf993ae140f3887805b521b7094536fb2ecd` | 2021-04-15 | `datar/dplyr/slice.py` | Fix slice | pandas-backend slice fix in removed dplyr module; now external backend plugin |
| `4d3984c933472d161982d9a765c0239dc82c51b0` | 2021-04-15 | `datar/core/grouped.py` | Fix slice | pandas-backend slice/grouped fixes in removed modules; now external backend plugin |
| `87005b67343212ac051e5312da10cc50187db0d7` | 2021-04-14 | `datar/dplyr/__init__.py` | Fix distinct | pandas-backend distinct fix in removed dplyr modules; now external backend plugin |
| `8ca0045c380bd0c8d0aa862e718ee2e3d284182b` | 2021-04-14 | `datar/core/grouped.py` | Fix filter | pandas-backend filter fix in removed dplyr modules; now external backend plugin |
| `b204380f8e745f363dd79402705e38c683995489` | 2021-04-14 | `datar/dplyr/summarise.py` | Fix summarise | pandas-backend summarise fix in removed dplyr module; now external backend plugin |
| `39d9943232c4f672b26ed3d674edd6fad648b749` | 2021-04-14 | `datar/dplyr/__init__.py` | Fix relocate | pandas-backend relocate fix in removed dplyr modules; now external backend plugin |
| `e74f3d3fc41ec13615bf306c55c989aa82114919` | 2021-04-14 | `datar/base/__init__.py` | Fix rowwise | pandas-backend rowwise fix in removed modules; now external backend plugin |
| `818c0c5adaa81941688b7a94d898fd040ec543aa` | 2021-04-14 | `datar/dplyr/__init__.py` | Fix if_else/case_when | pandas-backend if_else/case_when fix in removed dplyr modules; now external backend plugin |
| `a7166c76da8f3c63b02911a5ccb45d4731771c9d` | 2021-04-13 | `datar/core/utils.py` | Fix group_by | pandas-backend group_by fix in removed modules; now external backend plugin |
| `b8b1a9628c097d3817b52bb2d300ed8887d2b6d6` | 2021-04-13 | `datar/core/middlewares.py` | Fix across | pandas-backend across fix in removed modules; now external backend plugin |
| `9975267832919e1e0649da9a58a2ee09151ffb0b` | 2021-04-13 | `datar/core/grouped.py` | Fix arrange | pandas-backend arrange/group_by fix in removed modules; now external backend plugin |
| `8addd1a0aecd83a5f1c1613fa11460a67d843e80` | 2021-04-13 | `datar/base/__init__.py` | Fix group_by | pandas-backend group_by fix in removed modules; now external backend plugin |
| `77efbcede6a66025355bc0b359829cc9658fa4ec` | 2021-04-07 | `-` | Fix dependency | dependency metadata only (pyproject.toml) |
| `356dc80be526147b945bfba7b58668e3686f13e1` | 2021-04-07 | `datar/base/funcs.py` | Fix linting | typing/lint/style only - no runtime change |
| `45d04990dedbaf2aa87ff51dcee234c036761099` | 2021-04-07 | `datar/core/types.py` | Fix numpy warning, add python3.9 in CI | numpy warning suppression in removed datar.core.types module; no runtime path in current package |
| `027c88c68267ced9c128eb4e44b4bf2bb9e04b8c` | 2021-04-07 | `datar/dplyr/funcs.py` | Fix joins | pandas-backend joins fix in removed dplyr modules; now external backend plugin |
| `2e2790704e99516efcfd08acf5cb468e54c7ac97` | 2021-04-07 | `datar/dplyr/verbs.py` | Fix rowwise summarise | pandas-backend rowwise summarise fix in removed dplyr modules; now external backend plugin |
| `0743c5a869f288a2498d1c59154ebaceeec619ff` | 2021-04-05 | `datar/base/funcs.py` | Fix base.Re | historical base.Re/operator fix in removed modules; current base API exposes backend-dispatched stubs |
| `b03d7e2dba1c3a4f66e04029b135ba0fa0f75f1c` | 2021-04-03 | `datar/core/types.py` | Fix tests | test/type adjustments accompanying historical test fixes; no isolated runtime behaviour in current package |
| `8295c2599a11e02f25bf1911c0e2efda07cd0ce7` | 2021-03-31 | `datar/base/__init__.py` | Need to fix dplyr filter tests | pandas-backend filter/verb fixes in removed modules; now external backend plugin |
| `4e24ab766eb5077a5849a8334ad17e81542aa242` | 2021-03-30 | `datar/core/operator.py` | Fix notebooks | notebook example fixes and internal operator/verb changes in removed modules; no current runtime invariant |
| `753d8212c6b4fc8f056b6cbe233917e6ad75e650` | 2021-03-29 | `datar/core/middlewares.py` | FIx dplyr count | pandas-backend count fix in removed dplyr modules; now external backend plugin |
| `8d5d0cfb47b64faa40611693762930ce0b5fc364` | 2021-03-21 | `datar/core/middlewares.py` | Fix with latest pipda | compatibility update for newer pipda in removed internal modules; superseded by current pipda/backend architecture |
| `f9445e41cdc8be576f45214d313ca6ee2019130d` | 2021-03-06 | `datar/datasets/__init__.py` | Try fixing mkapi | docs/mkapi metadata compatibility only - no runtime behaviour change |
| `96dce80123a7f93d100287f46086190c1d5e4a05` | 2021-03-06 | `datar/datasets/__init__.py` | Try fixing mkapi | docs/mkapi metadata compatibility only - no runtime behaviour change |
| `7f7dff3c74289dd3efbfb07f8697bf059ffb6620` | 2021-03-05 | `datar/__init__.py` | Fix linting | typing/lint/style only - no runtime change |
| `c2ad6d6f16df8370ed1c6e5463327def909967ca` | 2021-02-25 | `plyrda/funcs.py` | Fix group_by | pre-0.1 plyrda group_by implementation fix; plyrda modules removed in pipda rewrite |
| `1a2b58238605c22a30c4c97883e199859e2b4395` | 2021-02-25 | `plyrda/funcs.py` | Fix arrange | pre-0.1 plyrda arrange implementation fix; plyrda modules removed in pipda rewrite |
| `77922176f17d88c22a36f7ba0ee33673baed5dd3` | 2021-02-25 | `plyrda/funcs.py` | Fix all across | pre-0.1 plyrda across implementation fix; plyrda modules removed in pipda rewrite |
| `83f107eb1e1f89f2f2cc6f326d88cbf48c998914` | 2021-02-25 | `plyrda/funcs.py` | Fix across | pre-0.1 plyrda across implementation fix; plyrda modules removed in pipda rewrite |
| `2c95fbd18300f6e15183460ec2035e3e01044b8b` | 2021-02-24 | `plyrda/contexts.py` | Fix select and mutate | pre-0.1 plyrda select/mutate implementation fix; plyrda modules removed in pipda rewrite |
| `782d38533e1266cce8a76657cd2ba04751eef077` | 2020-12-01 | `plyrda/utils.py` | Fix mutate with single dummy variable | pre-0.1 plyrda mutate implementation fix; plyrda modules removed in pipda rewrite |
| `997ddce6ecd667d2a072a79495c4d4b3bb5d3759` | 2020-11-29 | `-` | Fix docs | docs only (README/mkdocs docs) |
| `1849b1973071772dd0f53fef84a8c936763f6d61` | 2020-11-29 | `-` | FIx mkdocs and README | docs only (README/mkdocs docs) |

## New bugs discovered

While writing these tests a bug in the current code was found and is documented with a minimal reproducer in `tests/property/NEW_BUGS.md`; library code was not patched here:

- See tests/property/NEW_BUGS.md

## Pre-fix verification (parent run)

Each test's `pre_fix_commit` was checked out in a temporary git worktree, `tests/property/` was copied there, and the test was run with the repository venv (`PYTHONPATH=<worktree>`). "failed" = an assertion failed on pre-fix code; "errored" = collection/import error because a symbol or API used by the test did not exist yet at the pre-fix commit. Raw results: `tests/property/verification.json`.

| test nodeid | pre-fix commit | result at pre-fix | observed |
|---|---|---|---|
| `tests/property/test_invariants.py::test_datar_all_declaration_matches_exports` | `8f60357af03425a268e2ed9d8240cda28fda836a` | failed (assertion) at pre-fix | assert isinstance(datar.__all__, list) |
| `tests/property/test_invariants.py::test_nan_constant_is_shared_na` | `5c5b91926a6692c72fc9ed74e803005e848df580` | failed (assertion) at pre-fix | assert base.NaN is base.NA |
| `tests/property/test_invariants.py::test_c_error_message_reports_args_tuple` | `5c5b91926a6692c72fc9ed74e803005e848df580` | failed (assertion) at pre-fix | raise _NotImplementedByCurrentBackendError("c", *args) |
| `tests/property/test_invariants.py::test_verb_ast_fallback_env_precedence` | `876afac935a24c9309780dc5e6fc625b9fdaf93b` | failed (assertion) at pre-fix | E   Falsifying example: test_verb_ast_fallback_env_precedence( |
| `tests/property/test_invariants.py::test_pipe_matches_direct_call_and_does_not_mutate` | `5f2c6876bc0eb9edbdef7e39eb0264cb5f28e7f1` | failed (assertion) at pre-fix | E   ImportError: cannot import name 'pipe' from 'datar.misc' (/home/pwwang/github/.opt-run/property/prefix/datar-5f2c6876bc/datar/misc.py) |
| `tests/property/test_invariants.py::test_pipe_chaining_is_composition` | `5f2c6876bc0eb9edbdef7e39eb0264cb5f28e7f1` | failed (assertion) at pre-fix | E   ImportError: cannot import name 'pipe' from 'datar.misc' (/home/pwwang/github/.opt-run/property/prefix/datar-5f2c6876bc/datar/misc.py) |
| `tests/property/test_invariants.py::test_reframe_api_surface` | `66a505e4e8e39bc0c48e3463bec07e71f4ebde73` | failed (assertion) at pre-fix | raise AttributeError |
| `tests/property/test_invariants.py::test_dplyr_1_1_3_exports` | `5fe28998607dd961062ab877bdacd022018100b3` | failed (assertion) at pre-fix | E    +  where ['Any', 'intersect', 'setdiff', 'setequal', 'union', 'across', ...] = <module 'datar.dplyr' from '/home/pwwang/github/.opt-run/property/prefix/dat |
| `tests/property/test_invariants.py::test_rows_verbs_accept_backend_kwargs` | `726a8db070e31e095d3fa0489a8ed84083820447` | failed (assertion) at pre-fix | assert any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()) |
| `tests/property/test_invariants.py::test_allow_conflict_names_option_and_exports` | `0044a71f34b168beaf46511256452eb0d0d4d891` | failed (assertion) at pre-fix | assert get_option("allow_conflict_names") is False |
| `tests/property/test_invariants.py::test_misc_module_and_hook_consistency` | `326c00b95d596742417c234a26209a58adc13bb4` | failed (assertion) at pre-fix | E   ModuleNotFoundError: No module named 'datar.apis.misc' |
| `tests/property/test_invariants.py::test_backend_context_managers_restore` | `296ff8bf69d81fa49cb52f511b44ea1ad7e6e1e0` | failed (assertion) at pre-fix | E   ModuleNotFoundError: No module named 'datar.apis.misc' |
| `tests/property/test_invariants.py::test_all_import_has_no_warnings_or_duplicate_exports` | `18330681f42fe6117f314dcc229cd828f2852667` | failed (assertion) at pre-fix | 1 failed in 0.38s |
| `tests/property/test_invariants.py::test_config_file_sets_default_options` | `1e018fd9c2c13c53f3e3d38734ca568a240c1859` | errored at pre-fix | INTERNALERROR> ImportError: cannot import name 'CallingEnvs' from 'pipda.utils' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/utils.py) |
| `tests/property/test_invariants.py::test_options_return_contract_and_context` | `7357907430b2fa782ceed954bbe83447a05e382c` | errored at pre-fix |  |
| `tests/property/test_invariants.py::test_get_versions_basic_contract` | `36cca701b00c5ce77e8e7c699f0f2f8da75f6d7a` | errored at pre-fix | E   ImportError: cannot import name 'Reference' from 'pipda.symbolic' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/symbolic.py) |
| `tests/property/test_invariants.py::test_get_versions_includes_registered_plugin_versions` | `f04c67d9605c87952aa1e64b20a0fc8c8ce4fa9a` | PASSED at pre-fix (not demonstrated) | passed at the parent of 305a6e66 in 4 attempts: 305a6e66 is a squashed release commit (0.11.1) whose parent already exposes plugin-contributed versions; pre-fix |
| `tests/property/test_invariants.py::test_dataset_lookup_case_insensitive` | `8a3128e869de86c068ea5a13352139d881b66297` | errored at pre-fix |  |
| `tests/property/test_invariants.py::test_check_unique_handles_non_string_names` | `d47a2689f2cf9224fdffb01ce150664924c2c450` | errored at pre-fix | E   ImportError: cannot import name 'Reference' from 'pipda.symbolic' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/symbolic.py) |
| `tests/property/test_invariants.py::test_check_unique_single_underscore_suffix` | `85a5ef576c59df3ad89cb7a24c27f1d25acbd81e` | errored at pre-fix | E   ImportError: cannot import name 'Reference' from 'pipda.symbolic' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/symbolic.py) |
| `tests/property/test_invariants.py::test_calendar_alphabet_constants_complete` | `0814390dc43979b2bd26aba8f97886c8907c6bbb` | errored at pre-fix |  |
| `tests/property/test_invariants.py::test_trimws_exported` | `a73bddd624e2467928045c3038b343cf0487f005` | errored at pre-fix |  |
| `tests/property/test_invariants.py::test_make_names_exported` | `a5697fb29668de0bae659cf33eb4f4d3d9ee7483` | errored at pre-fix |  |
| `tests/property/test_invariants.py::test_paste_exported_and_registered` | `4a22c68d88916b176d2db34781d5c37aa2521810` | errored at pre-fix | E   ImportError: cannot import name 'Reference' from 'pipda.symbolic' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/symbolic.py) |
| `tests/property/test_invariants.py::test_which_and_vector_functions_exported` | `000f7275f5886625c4c0db3a7cd6e28b85c09818` | errored at pre-fix | E   ImportError: cannot import name 'Reference' from 'pipda.symbolic' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/symbolic.py) |
| `tests/property/test_invariants.py::test_forcats_surface_exported` | `4052194f968ed247a7eb2bac2c8fb85edf783018` | errored at pre-fix |  |
| `tests/property/test_invariants.py::test_tidyr_core_verbs_exported` | `15c00d215688243e54b08ee7dd4986e8e8ffd579` | errored at pre-fix | E   ImportError: cannot import name 'Reference' from 'pipda.symbolic' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/symbolic.py) |
| `tests/property/test_invariants.py::test_pivot_longer_signature_no_typo` | `befe8b813689a57f02d80bb0739c452e43805ff4` | errored at pre-fix | INTERNALERROR> ImportError: cannot import name 'CallingEnvs' from 'pipda.utils' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/utils.py) |
| `tests/property/test_invariants.py::test_drop_na_signature_renamed_how` | `72ab95713716037e9174d0be147d737cd28b7442` | errored at pre-fix | E   ImportError: cannot import name 'Reference' from 'pipda.symbolic' (/home/pwwang/github/datar/.venv/lib/python3.9/site-packages/pipda/symbolic.py) |

Summary: 29 mapped tests; PASSED: 1, errored: 15, failed (assertion): 13.
