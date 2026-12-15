"""General property tests for datar core invariants restored by historical fixes."""
import importlib
import importlib.util
import inspect
import io
import math
import os
import subprocess
import sys
import warnings
from contextlib import redirect_stdout
from pathlib import Path

import pytest
from hypothesis import assume, given, settings, strategies as st

SETTINGS = settings(max_examples=50, deadline=None, database=None)


def _pipe_apply(data, func, *args, **kwargs):
    from datar.misc import pipe

    return data >> pipe(func, *args, **kwargs)


def _pipe_twice(data, first, second):
    from datar.misc import pipe

    return data >> pipe(first) >> pipe(second)


def _clear_datar_env():
    for key in list(os.environ):
        if key.startswith("DATAR_") and key.endswith("_AST_FALLBACK"):
            del os.environ[key]


# --- core / top-level package -------------------------------------------------

def test_datar_all_declaration_matches_exports():
    import datar

    assert isinstance(datar.__all__, list)
    expected = {
        "f",
        "options",
        "get_option",
        "options_context",
        "get_versions",
    }
    assert set(datar.__all__) == expected
    assert len(datar.__all__) == len(set(datar.__all__))

    namespace = {}
    exec("from datar import *", namespace)
    exported = {name for name in namespace if not name.startswith("__")}
    assert exported == expected
    for name in expected:
        assert export_matches(datar, namespace, name)


def export_matches(module, namespace, name):
    return namespace[name] is getattr(module, name)


def test_nan_constant_is_shared_na():
    import datar.base as base

    assert base.NaN is base.NA
    assert math.isnan(base.NA)
    assert math.isnan(base.NaN)
    assert base.NULL is None
    assert base.TRUE is True
    assert base.FALSE is False
    assert math.isinf(base.Inf) and base.Inf > 0


@SETTINGS
@given(
    args=st.tuples(
        st.one_of(st.integers(), st.text(max_size=3), st.none()),
        st.one_of(st.integers(), st.text(max_size=3), st.none()),
    )
)
def test_c_error_message_reports_args_tuple(args):
    import datar.base as base
    from datar.core.utils import NotImplementedByCurrentBackendError

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(NotImplementedByCurrentBackendError) as exc:
            base.c_(*args)
    message = str(exc.value)
    assert "'c'" in message
    assert "data type: tuple" in message



@SETTINGS
@given(
    verb=st.sampled_from(["mutate", "filter_", "select__", "col_name", "lag", "x"]),
    global_val=st.one_of(st.none(), st.sampled_from(["", "piping", "normal", "raise"])),
    per_val=st.one_of(st.none(), st.sampled_from(["", "piping", "normal", "raise", "other"])),
)
def test_verb_ast_fallback_env_precedence(verb, global_val, per_val):
    from datar.core.verb_env import get_verb_ast_fallback

    saved = dict(os.environ)
    try:
        _clear_datar_env()
        per_key = f"DATAR_{verb.rstrip('_').upper()}_AST_FALLBACK"
        if global_val is not None:
            os.environ["DATAR_VERB_AST_FALLBACK"] = global_val
        if per_val is not None:
            os.environ[per_key] = per_val

        expected = per_val or global_val or None
        assert get_verb_ast_fallback(verb) == expected
        assert get_verb_ast_fallback(verb.lower()) == expected
    finally:
        os.environ.clear()
        os.environ.update(saved)


@SETTINGS
@given(
    value=st.one_of(
        st.integers(),
        st.text(max_size=8),
        st.lists(st.integers(), max_size=5),
        st.dictionaries(st.text(max_size=4), st.integers(), max_size=4),
        st.none(),
    ),
    extra=st.integers(),
)
def test_pipe_matches_direct_call_and_does_not_mutate(value, extra):
    from datar.misc import pipe

    def identity(data):
        return data

    def with_args(data, arg, kw=None):
        return (data, arg, kw)

    assert _pipe_apply(value, identity) == identity(value)
    assert _pipe_apply(value, with_args, extra, kw=extra) == with_args(
        value, extra, kw=extra
    )

    snapshot = repr(value)
    result = _pipe_apply(value, with_args, extra, kw=extra)
    assert result == (value, extra, extra)
    assert repr(value) == snapshot


@SETTINGS
@given(starts=st.integers(min_value=-50, max_value=50))
def test_pipe_chaining_is_composition(starts):
    from datar.misc import pipe

    f = lambda x: x * 2 + 7
    g = lambda x: (x - 3) * 5
    assert _pipe_twice(starts, f, g) == g(f(starts))


# --- API surface and signatures ----------------------------------------------

def test_reframe_api_surface():
    import datar.all as all_mod
    import datar.dplyr as dplyr
    from datar.core.utils import NotImplementedByCurrentBackendError

    func = dplyr.reframe
    assert "reframe" in dplyr.__all__
    assert "reframe" in all_mod.__all__
    assert all_mod.reframe is func
    params = inspect.signature(func).parameters
    assert "_data" in params
    assert any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    with pytest.raises(NotImplementedByCurrentBackendError):
        func(None)


@SETTINGS
@given(name=st.sampled_from(["pick", "symdiff", "consecutive_id", "case_match", "cross_join"]))
def test_dplyr_1_1_3_exports(name):
    import datar.all as all_mod
    import datar.dplyr as dplyr

    assert name in dplyr.__all__
    assert name in all_mod.__all__
    assert callable(getattr(dplyr, name))
    assert getattr(all_mod, name) is getattr(dplyr, name)


@SETTINGS
@given(name=st.sampled_from([
    "rows_insert",
    "rows_update",
    "rows_upsert",
    "rows_append",
    "rows_delete",
    "rows_patch",
]))
def test_rows_verbs_accept_backend_kwargs(name):
    import datar.dplyr as dplyr

    params = inspect.signature(getattr(dplyr, name)).parameters
    assert "x" in params and "y" in params
    assert any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())
    assert "copy" not in params
    assert "in_place" not in params
    if name != "rows_append":
        assert params["by"].default is None


@SETTINGS
@given(flag=st.booleans())
def test_allow_conflict_names_option_and_exports(flag):
    import datar.all as all_mod
    import datar.base as base
    import datar.dplyr as dplyr
    from datar.core.options import OPTIONS, get_option, options, options_context

    saved = dict(OPTIONS)
    try:
        assert get_option("allow_conflict_names") is False
        assert "import_names_conflict" not in OPTIONS

        for mod in (base, dplyr, all_mod):
            conflicts = getattr(mod, "_conflict_names", set())
            assert not (set(mod.__all__) & set(conflicts))
        for conflict in base._conflict_names:
            assert f"{conflict}_" in base.__all__

        with options_context(allow_conflict_names=flag):
            assert get_option("allow_conflict_names") is flag
            assert flag is True or get_option("allow_conflict_names") is False
        assert get_option("allow_conflict_names") is False
    finally:
        OPTIONS.clear()
        OPTIONS.update(saved)


def test_misc_module_and_hook_consistency():
    import datar.all as all_mod
    import datar.apis.misc as apis_misc
    import datar.misc as misc
    from datar.core.plugin import plugin
    from simplug import NoSuchHookSpec

    assert importlib.util.find_spec("datar.other") is None
    assert importlib.util.find_spec("datar.apis.other") is None
    assert hasattr(plugin.hooks, "misc_api")
    try:
        getattr(plugin.hooks, "other_api")
    except NoSuchHookSpec:
        pass
    else:
        raise AssertionError("legacy other_api hook should not exist")

    assert callable(misc.pipe)
    assert misc.pipe is all_mod.pipe
    assert callable(apis_misc.array_ufunc)
    assert "pipe" in all_mod.__all__


@SETTINGS
@given(
    outer=st.text(min_size=1, max_size=6),
    inner=st.text(min_size=1, max_size=6),
)
def test_backend_context_managers_restore(outer, inner):
    from datar.apis.misc import array_ufunc
    from datar.base import c
    from datar.core.operator import DatarOperator

    old_op = DatarOperator.backend
    DatarOperator.backend = outer
    try:
        with DatarOperator.with_backend(inner):
            assert DatarOperator.backend == inner
            with DatarOperator.with_backend("nested"):
                assert DatarOperator.backend == "nested"
            assert DatarOperator.backend == inner
        assert DatarOperator.backend == outer
    finally:
        DatarOperator.backend = old_op

    old_c = c.backend
    c.backend = outer
    try:
        with c.with_backend(inner):
            assert c.backend == inner
            with c.with_backend("nested"):
                assert c.backend == "nested"
            assert c.backend == inner
        assert c.backend == outer
    finally:
        c.backend = old_c

    old_uf = array_ufunc.backend
    array_ufunc.backend = outer
    try:
        with array_ufunc.with_backend(inner):
            assert array_ufunc.backend == inner
            with array_ufunc.with_backend("nested"):
                assert array_ufunc.backend == "nested"
            assert array_ufunc.backend == inner
        assert array_ufunc.backend == outer
    finally:
        array_ufunc.backend = old_uf


def test_all_import_has_no_warnings_or_duplicate_exports():
    import datar
    import datar.all as all_mod
    import datar.dplyr as dplyr
    import datar.forcats as forcats
    import datar.misc as misc
    import datar.tibble as tibble
    import datar.tidyr as tidyr

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        reloaded = importlib.reload(all_mod)
    assert caught == []

    names = reloaded.__all__
    assert len(names) == len(set(names))
    assert all(not name.startswith("_") for name in names)
    for name in names:
        assert hasattr(reloaded, name)

    for mod in (datar.base, dplyr):
        expected = set(mod.__all__) - set(mod._conflict_names)
        assert expected <= set(names)
    for mod in (forcats, tibble, tidyr, misc):
        expected = {
            name
            for name, value in vars(mod).items()
            if not name.startswith("_")
            and callable(value)
            and getattr(value, "__module__", "").startswith("datar")
        }
        assert expected <= set(names)


def test_config_file_sets_default_options(tmp_path):
    root = Path(__file__).resolve().parents[2]
    with_cfg = tmp_path / "with_cfg"
    without_cfg = tmp_path / "without_cfg"
    with_cfg.mkdir()
    without_cfg.mkdir()
    (with_cfg / ".datar.toml").write_text(
        "allow_conflict_names = true\n", encoding="utf-8"
    )

    script = (
        "from datar import get_option; "
        "print(repr(get_option('allow_conflict_names')))"
    )

    def run(cwd):
        env = dict(os.environ)
        env["PYTHONPATH"] = str(root)
        env["HOME"] = str(tmp_path)
        proc = subprocess.run(
            [sys.executable, "-c", script],
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
        return proc.stdout.strip()

    assert run(with_cfg) == "True"
    assert run(without_cfg) == "False"


@SETTINGS
@given(first=st.booleans(), second=st.booleans())
def test_options_return_contract_and_context(first, second):
    from datar.core.options import OPTIONS, get_option, options, options_context

    saved = dict(OPTIONS)
    try:
        initial = get_option("allow_conflict_names")
        old = options(allow_conflict_names=first, _return=True)
        assert dict(old) == {"allow_conflict_names": initial}
        assert get_option("allow_conflict_names") is first

        selected = options("allow_conflict_names")
        assert selected["allow_conflict_names"] is first
        assert get_option("allow_conflict_names") is first

        ret = options(allow_conflict_names=second, _return=False)
        assert ret is None
        assert get_option("allow_conflict_names") is second

        old2 = options("allow_conflict_names", allow_conflict_names=first)
        assert old2["allow_conflict_names"] is second
        assert get_option("allow_conflict_names") is first

        with options_context(allow_conflict_names=second):
            assert get_option("allow_conflict_names") is second
            with options_context(allow_conflict_names=not first):
                assert get_option("allow_conflict_names") is not first
            assert get_option("allow_conflict_names") is second
        assert get_option("allow_conflict_names") is first

        copied = options()
        copied["allow_conflict_names"] = not first
        assert get_option("allow_conflict_names") is first
    finally:
        OPTIONS.clear()
        OPTIONS.update(saved)


def test_get_versions_basic_contract():
    import datar

    versions = datar.get_versions(prnt=False)
    for key in ("python", "datar", "simplug", "executing", "pipda"):
        assert key in versions
        assert isinstance(versions[key], str) and versions[key]
    assert versions["datar"] == datar.__version__
    assert datar.get_versions(prnt=False) == versions

    buffer = io.StringIO()
    with redirect_stdout(buffer):
        assert datar.get_versions() is None
    keylen = max(map(len, versions))
    lines = buffer.getvalue().splitlines()
    for key in versions:
        assert any(line.startswith(key.ljust(keylen) + ": ") for line in lines)


_PROBE_PLUGIN = None
_PROBE_VERSION = None


def _ensure_probe_plugin():
    global _PROBE_PLUGIN
    if _PROBE_PLUGIN is not None:
        return _PROBE_PLUGIN

    from datar.core.plugin import plugin

    class VersionProbePlugin:
        @plugin.impl
        def get_versions():
            return {"probe_version": _PROBE_VERSION}

    before = set(plugin.get_all_plugin_names())
    plugin.register(VersionProbePlugin)
    after = set(plugin.get_all_plugin_names())
    new_names = after - before
    name = next(iter(new_names)) if new_names else "versionprobeplugin"
    _PROBE_PLUGIN = plugin.get_plugin(name)
    return _PROBE_PLUGIN


@SETTINGS
@given(version=st.from_regex(r"\d+\.\d+\.\d+", fullmatch=True))
def test_get_versions_includes_registered_plugin_versions(version):
    global _PROBE_VERSION
    from datar import get_versions

    _PROBE_VERSION = version
    probe = _ensure_probe_plugin()
    probe.enable()
    try:
        versions = get_versions(prnt=False)
        assert versions["probe_version"] == version
        for key in ("python", "datar", "simplug", "executing", "pipda"):
            assert key in versions
    finally:
        probe.disable()


# --- data, names, constants ---------------------------------------------------

@SETTINGS
@given(key=st.sampled_from(sorted(importlib.import_module("datar.data.metadata").metadata)))
def test_dataset_lookup_case_insensitive(key):
    import datar.data as data
    from datar.core.utils import NotImplementedByCurrentBackendError

    metadata = importlib.import_module("datar.data.metadata").metadata
    assert key in metadata
    assert key in data.descr_datasets(key)

    variants = {key, key.upper(), key.capitalize()}
    for variant in variants:
        if not variant.isidentifier():
            continue
        with pytest.raises(NotImplementedByCurrentBackendError) as exc:
            getattr(data, variant)
        assert f"'{key.lower()}'" in str(exc.value)


@SETTINGS
@given(
    items=st.lists(
        st.one_of(
            st.integers(min_value=0, max_value=1000),
            st.floats(min_value=0.5, max_value=100.5, allow_nan=False, allow_infinity=False),
            st.booleans(),
        ),
        max_size=8,
    )
)
def test_check_unique_handles_non_string_names(items):
    from datar.core.names import NameNonUniqueError, repair_names

    assume(all(items.count(item) == 1 for item in items))
    assert repair_names(items, "check_unique") == items
    with pytest.raises(NameNonUniqueError):
        repair_names([0, 0], "check_unique")


@SETTINGS
@given(
    stem=st.from_regex(r"[A-Za-z][A-Za-z]{0,6}", fullmatch=True),
    digits=st.from_regex(r"[0-9]{1,2}", fullmatch=True),
)
def test_check_unique_single_underscore_suffix(stem, digits):
    from datar.core.names import NameNonUniqueError, repair_names

    single = f"{stem}_{digits}"
    assert repair_names([single], "check_unique") == [single]
    with pytest.raises(NameNonUniqueError):
        repair_names([f"{stem}__{digits}"], "check_unique")
    with pytest.raises(NameNonUniqueError):
        repair_names([f"{stem}__"], "check_unique")


@SETTINGS
@given(
    index=st.integers(min_value=0, max_value=25),
    month=st.integers(min_value=0, max_value=11),
)
def test_calendar_alphabet_constants_complete(index, month):
    import string

    from datar.base import LETTERS, letters, month_abb, month_name

    assert letters == list(string.ascii_lowercase)
    assert LETTERS == list(string.ascii_uppercase)
    assert letters[index] == string.ascii_lowercase[index]
    assert LETTERS[index] == string.ascii_uppercase[index]
    assert len(month_name) == 12
    assert len(month_abb) == 12
    assert month_abb == [name[:3] for name in month_name]
    assert len(month_name[month]) > 2
    assert isinstance(month_abb[month], str) and len(month_abb[month]) == 3


def test_trimws_exported():
    import datar.all as all_mod
    import datar.base as base

    assert "trimws" in base.__all__
    assert "trimws" in all_mod.__all__
    assert callable(base.trimws)
    assert all_mod.trimws is base.trimws


def test_make_names_exported():
    import datar.all as all_mod
    import datar.base as base

    assert "make_names" in base.__all__
    assert "make_names" in all_mod.__all__
    assert callable(base.make_names)
    assert all_mod.make_names is base.make_names
    params = inspect.signature(base.make_names).parameters
    assert "names" in params and "unique" in params


def test_paste_exported_and_registered():
    import datar.all as all_mod
    import datar.base as base

    for name in ("paste", "paste0"):
        assert name in base.__all__
        assert name in all_mod.__all__
        assert callable(getattr(base, name))
        assert getattr(all_mod, name) is getattr(base, name)
    assert "sep" in inspect.signature(base.paste).parameters
    assert "collapse" in inspect.signature(base.paste).parameters


@SETTINGS
@given(name=st.sampled_from(["which", "which_min", "which_max", "cov", "var", "max_"]))
def test_which_and_vector_functions_exported(name):
    import datar.all as all_mod
    import datar.base as base

    assert name in base.__all__
    assert name in all_mod.__all__
    assert callable(getattr(base, name))
    assert getattr(all_mod, name) is getattr(base, name)


def test_forcats_surface_exported():
    import datar.all as all_mod
    import datar.forcats as forcats

    assert callable(forcats.fct_inorder)
    assert callable(forcats.fct_count)
    public_funcs = {
        name
        for name, value in vars(forcats).items()
        if not name.startswith("_")
        and callable(value)
        and getattr(value, "__module__", "").startswith("datar")
    }
    assert "fct_inorder" in public_funcs
    for name in public_funcs:
        assert name in all_mod.__all__
        assert getattr(all_mod, name) is getattr(forcats, name)


@SETTINGS
@given(name=st.sampled_from([
    "chop",
    "unchop",
    "pack",
    "unpack",
    "nest",
    "unnest",
    "expand",
    "expand_grid",
    "complete",
    "drop_na",
    "fill",
    "replace_na",
    "pivot_longer",
    "pivot_wider",
]))
def test_tidyr_core_verbs_exported(name):
    import datar.all as all_mod
    import datar.tidyr as tidyr

    assert callable(getattr(tidyr, name))
    assert name in all_mod.__all__
    assert getattr(all_mod, name) is getattr(tidyr, name)


def test_pivot_longer_signature_no_typo():
    import datar.tidyr as tidyr

    params = inspect.signature(tidyr.pivot_longer).parameters
    assert "names_dtypes" in params
    assert "values_dtypes" in params
    assert not any(name.endswith("dtypess") for name in params)


def test_drop_na_signature_renamed_how():
    import datar.tidyr as tidyr

    params = inspect.signature(tidyr.drop_na).parameters
    assert "how" not in params
    assert any(name in params for name in ("_how", "how_"))
    how_param = params.get("_how") or params.get("how_")
    assert how_param.default == "any"
