import logging
import pytest
from hypothesis import given, settings, strategies as st

from datar.core.names import repair_names
from datar.core.options import options, options_context, get_option


@given(st.lists(st.one_of(st.text(max_size=5), st.none()), max_size=6))
@settings(max_examples=100, deadline=None)
def test_repair_names_minimal_property(names):
    out = repair_names(list(names), "minimal")
    assert all(isinstance(x, str) for x in out)
    assert len(out) == len(names)


@given(st.lists(st.one_of(st.text(alphabet="abc_x", max_size=6), st.none()), max_size=6))
@settings(max_examples=100, deadline=None)
def test_repair_names_unique_is_unique_and_idempotent(names):
    logging.getLogger("datar").setLevel(logging.CRITICAL)
    r1 = repair_names(list(names), "unique")
    assert len(set(r1)) == len(r1), (names, r1)
    assert repair_names(list(r1), "unique") == r1


@pytest.mark.xfail(strict=True, reason=(
    "repair_names(names, 'unique') can return duplicates: ['x_', 'x_', "
    "'x___0'] -> ['x___0', 'x___1', 'x___0'] because the generated suffix "
    "for a neat name ending in '_' becomes '___i', which the strip regex "
    "(?<!_)_{1,2}\\d+ no longer recognizes."
))
def test_repair_names_unique_uniqueness():
    out = repair_names(["x_", "x_", "x___0"], "unique")
    assert len(set(out)) == len(out), out


@pytest.mark.xfail(strict=True, reason=(
    "repair_names(names, 'universal') is not idempotent: ['0'] -> ['_0'] -> "
    "['__0'], because _repair_names_unique strips the leading _<digits> added "
    "by the universal sanitizer."
))
def test_repair_names_universal_idempotent():
    once = repair_names(["0"], "universal")
    assert repair_names(list(once), "universal") == once


@pytest.mark.xfail(strict=True, reason=(
    "options_context has no try/finally around yield, so an exception inside "
    "the block leaves the global OPTIONS modified."
))
def test_options_context_restores_on_exception():
    before = get_option("allow_conflict_names")
    try:
        with pytest.raises(RuntimeError):
            with options_context(allow_conflict_names=not before):
                raise RuntimeError("boom")
        assert get_option("allow_conflict_names") == before
    finally:
        options(allow_conflict_names=before)


@pytest.mark.xfail(strict=True, reason=(
    "options(name=value) raises KeyError for an unregistered name because it "
    "reads OPTIONS[key] before setting it, although the docstring says it can "
    "create/set an option."
))
def test_options_can_create_new_option():
    options(__inv_new_option=5)
    assert options("__inv_new_option") == 5


def test_options_read_returns_copy():
    from datar.core.options import OPTIONS
    copy = options()
    copy["backends"] = ["mutated"]
    assert OPTIONS["backends"] != ["mutated"]
