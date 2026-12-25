from raphtory import Graph, Prop, PropType
from utils import expect_unify_error, assert_in_all
from decimal import Decimal
from datetime import datetime, timezone
import pytest
import numpy as np


def test_list_u64s():
    xs = Prop.list([Prop.u64(1), Prop.u64(2), Prop.u64(3)])
    assert xs.dtype() == PropType.list(PropType.u64())
    assert repr(xs) == "[1, 2, 3]"


def test_list_i32s():
    xs = Prop.list([Prop.i32(-12), Prop.i32(0), Prop.i32(7)])
    assert xs.dtype() == PropType.list(PropType.i32())
    assert repr(xs) == "[-12, 0, 7]"


def test_list_from_python_ints():
    xs = Prop.list([1, 2, 3, 4])
    assert xs.dtype() == PropType.list(PropType.i64())
    assert repr(xs) == "[1, 2, 3, 4]"


def test_list_from_python_f64s():
    xs = Prop.list([1.5, 2.5, 3.0])
    assert xs.dtype() == PropType.list(PropType.f64())
    assert repr(xs) == "[1.5, 2.5, 3]"


def test_list_from_strings():
    xs = Prop.list(["a", "bb", "ccc"])
    assert xs.dtype() == PropType.list(PropType.str())
    assert repr(xs) == '["a", "bb", "ccc"]'


def test_list_from_bools():
    xs = Prop.list([True, False, True])
    assert xs.dtype() == PropType.list(PropType.bool())
    assert repr(xs) == "[true, false, true]"


def test_numpy_bool_is_stored_as_bool():
    g = Graph()
    g.add_node(1, "a", properties={"yes": np.bool_(True), "no": np.bool_(False)})
    props = g.node("a").properties
    assert props.get("yes") is True
    assert props.get("no") is False
    assert props.get_dtype_of("yes") == PropType.bool()


@pytest.mark.parametrize("value", [2**63 - 1, -(2**63)])
def test_int_at_the_i64_bounds_is_stored_as_i64(value):
    g = Graph()
    g.add_node(1, "a", properties={"x": value})
    props = g.node("a").properties
    assert props.get("x") == value
    assert props.get_dtype_of("x") == PropType.i64()


@pytest.mark.parametrize("value", [2**63, 2**64, -(2**63) - 1, 2**200])
def test_int_beyond_i64_is_refused(value):
    g = Graph()
    with pytest.raises(TypeError, match="must fit in i64"):
        g.add_node(1, "a", properties={"x": value})
    with pytest.raises(TypeError):
        g.add_node(1, "a", properties={"xs": [1, value]})


def test_int_beyond_i64_through_an_explicit_type():
    g = Graph()
    g.add_node(
        1, "a", properties={"u": Prop.u64(2**64 - 1), "d": Prop.decimal(2**64 + 1)}
    )
    props = g.node("a").properties
    assert props.get("u") == 2**64 - 1
    assert props.get("d") == Decimal(2**64 + 1)


def test_list_from_decimals():
    xs = Prop.list([Decimal("1.25"), Decimal("2.50")])
    assert xs.dtype() == PropType.list(PropType.decimal(2))
    assert repr(xs) == "[1.25, 2.50]"


def test_list_empty():
    xs = Prop.list([])
    # No `PropType` constructor spells Empty, so this one stays a string check.
    assert str(xs.dtype()) == "List(Empty)"
    assert repr(xs) == "[]"


def test_list_rejects_heterogeneous_mixed_variants():
    expect_unify_error(lambda: Prop.list([Prop.u8(7), Prop.u16(65535)]).dtype())


def test_list_rejects_heterogeneous_python_mixed_scalars():
    expect_unify_error(lambda: Prop.list([1, "Shivam"]).dtype())


def test_map_u64s():
    xs = Prop.map({"a": Prop.u64(1), "b": Prop.u64(2), "c": Prop.u64(3)})
    assert xs.dtype() == PropType.map(
        {"a": PropType.u64(), "b": PropType.u64(), "c": PropType.u64()}
    )
    assert_in_all(repr(xs), ['"a": 1', '"b": 2', '"c": 3'])


def test_map_i32s():
    xs = Prop.map({"neg": Prop.i32(-12), "zero": Prop.i32(0), "pos": Prop.i32(7)})
    assert xs.dtype() == PropType.map(
        {"neg": PropType.i32(), "zero": PropType.i32(), "pos": PropType.i32()}
    )
    assert_in_all(repr(xs), ['"neg": -12', '"zero": 0', '"pos": 7'])


def test_map_from_python_ints():
    xs = Prop.map({"a": 1, "b": 2, "c": 3, "d": 4})
    assert xs.dtype() == PropType.map({k: PropType.i64() for k in ("a", "b", "c", "d")})
    assert_in_all(repr(xs), ['"a": 1', '"b": 2', '"c": 3', '"d": 4'])


def test_map_from_python_f64s():
    xs = Prop.map({"x": 1.5, "y": 2.5, "z": 3.0})
    assert xs.dtype() == PropType.map({k: PropType.f64() for k in ("x", "y", "z")})
    assert_in_all(repr(xs), ['"x": 1.5', '"y": 2.5', '"z": 3'])


def test_map_from_strings():
    xs = Prop.map({"k1": "a", "k2": "bb", "k3": "ccc"})
    assert xs.dtype() == PropType.map({k: PropType.str() for k in ("k1", "k2", "k3")})
    assert_in_all(repr(xs), ['"k1": "a"', '"k2": "bb"', '"k3": "ccc"'])


def test_map_from_bools():
    xs = Prop.map({"t": True, "f": False, "t2": True})
    assert xs.dtype() == PropType.map({k: PropType.bool() for k in ("t", "f", "t2")})
    assert_in_all(repr(xs), ['"t": true', '"f": false', '"t2": true'])


def test_map_from_decimals():
    xs = Prop.map({"a": Decimal("1.25"), "b": Decimal("2.50")})
    assert xs.dtype() == PropType.map(
        {"a": PropType.decimal(2), "b": PropType.decimal(2)}
    )
    assert_in_all(repr(xs), ['"a": 1.25', '"b": 2.50'])


def test_map_empty():
    xs = Prop.map({})
    assert xs.dtype() == PropType.map({})
    assert repr(xs) == "{}"


def test_map_rejects_non_string_keys():
    with pytest.raises(TypeError):
        Prop.map({1: Prop.u64(1)})


def test_map_allows_heterogeneous_mixed_variants():
    xs = Prop.map({"a": Prop.u8(7), "b": Prop.u16(65535)})
    assert xs.dtype() == PropType.map({"a": PropType.u8(), "b": PropType.u16()})
    assert_in_all(repr(xs), ['"a": 7', '"b": 65535'])


def test_map_allows_heterogeneous_python_mixed_scalars():
    xs = Prop.map({"a": 1, "b": "Shivam"})
    assert xs.dtype() == PropType.map({"a": PropType.i64(), "b": PropType.str()})
    assert_in_all(repr(xs), ['"a": 1', '"b": "Shivam"'])


def test_map_with_nested_lists_homogeneous_inner_ok():
    xs = Prop.map(
        {
            "x": Prop.list([Prop.u64(1), Prop.u64(2)]),
            "y": Prop.list([Prop.u64(3)]),
        }
    )
    assert xs.dtype() == PropType.map(
        {k: PropType.list(PropType.u64()) for k in ("x", "y")}
    )
    assert_in_all(repr(xs), ['"x": [1, 2]', '"y": [3]'])


def test_map_with_nested_lists_values_can_have_different_inner_types():
    xs = Prop.map(
        {
            "x": Prop.list([Prop.u64(1), Prop.u64(2)]),
            "y": Prop.list([Prop.i64(-1), Prop.i64(0)]),
        }
    )
    assert xs.dtype() == PropType.map(
        {"x": PropType.list(PropType.u64()), "y": PropType.list(PropType.i64())}
    )
    assert_in_all(repr(xs), ['"x": [1, 2]', '"y": [-1, 0]'])


def test_map_with_nested_list_that_is_heterogeneous_rejected():
    expect_unify_error(
        lambda: Prop.map(
            {
                "bad": Prop.list([Prop.u64(1), Prop.i64(-1)]),
            }
        ).dtype()
    )


def test_aware_datetime():
    dt = datetime(2024, 6, 1, 12, 30, 45, tzinfo=timezone.utc)
    p = Prop.aware_datetime(dt)
    assert p.dtype() == PropType.datetime()
    assert "2024-06-01" in repr(p)


def test_aware_datetime_treats_naive_as_utc():
    """Naive datetimes are accepted and interpreted as UTC, consistent with
    how `EventTime` and other Raphtory time inputs handle them."""
    naive = datetime(2024, 6, 1, 12, 30, 45)
    aware = datetime(2024, 6, 1, 12, 30, 45, tzinfo=timezone.utc)
    assert Prop.aware_datetime(naive) == Prop.aware_datetime(aware)


def test_naive_datetime():
    dt = datetime(2024, 6, 1, 12, 30, 45)
    p = Prop.naive_datetime(dt)
    assert p.dtype() == PropType.naive_datetime()
    assert "2024-06-01" in repr(p)


def test_decimal_from_string():
    p = Prop.decimal("1234.5678")
    # Decimal stores scale; dtype reports it.
    assert p.dtype() == PropType.decimal(4)


def test_decimal_from_negative_string():
    p = Prop.decimal("-0.001")
    assert p.dtype() == PropType.decimal(3)


def test_decimal_from_string_zero_scale():
    p = Prop.decimal("42")
    assert str(p.dtype()) == "Decimal { scale: 0 }"


def test_decimal_from_python_decimal():
    p = Prop.decimal(Decimal("99.99"))
    assert str(p.dtype()) == "Decimal { scale: 2 }"


def test_decimal_from_python_decimal_high_precision():
    """`decimal.Decimal` preserves precision regardless of float limits."""
    p = Prop.decimal(Decimal("1.234567890123456789012345"))
    assert str(p.dtype()) == "Decimal { scale: 24 }"


class DecimalFloat(float):
    pass


class DecimalLabel(str):
    pass


class Money(Decimal):
    pass


@pytest.mark.parametrize(
    "value, expected",
    [
        (DecimalFloat(0.5), 0.5),
        (DecimalLabel("hello"), "hello"),
        (Money("1.10000000000000000001"), Decimal("1.10000000000000000001")),
    ],
)
def test_decimal_is_detected_by_type_not_name(value, expected):
    g = Graph()
    g.add_node(1, "a", properties={"p": value})
    stored = g.node("a").properties.get("p")
    assert stored == expected
    assert type(stored) is type(expected)


def test_decimal_from_python_decimal_subclass():
    p = Prop.decimal(Money("1.10000000000000000001"))
    assert str(p.dtype()) == "Decimal { scale: 20 }"


def test_decimal_from_int():
    p = Prop.decimal(7)
    assert str(p.dtype()) == "Decimal { scale: 0 }"


def test_decimal_from_negative_int():
    p = Prop.decimal(-42)
    assert str(p.dtype()) == "Decimal { scale: 0 }"


def test_decimal_from_large_int():
    p = Prop.decimal(2**62)
    assert str(p.dtype()) == "Decimal { scale: 0 }"


def test_decimal_from_float():
    p = Prop.decimal(1.5)
    assert "Decimal" in str(p.dtype())


def test_decimal_from_negative_float():
    p = Prop.decimal(-3.25)
    assert "Decimal" in str(p.dtype())


@pytest.mark.parametrize("value", [0.1, 3.14, -2.5e-7, 1e20])
def test_decimal_from_float_reads_its_shortest_repr(value):
    g = Graph()
    g.add_node(1, "n", properties={"x": Prop.decimal(value)})
    assert g.node("n").properties.get("x") == Decimal(str(value))


@pytest.mark.parametrize("value", [1e300, float("nan"), float("inf")])
def test_decimal_rejects_float_without_a_decimal(value):
    with pytest.raises(TypeError):
        Prop.decimal(value)


def test_decimal_rejects_non_numeric_string():
    with pytest.raises(TypeError):
        Prop.decimal("not a number")


def test_decimal_rejects_unsupported_type():
    with pytest.raises(TypeError):
        Prop.decimal([1, 2, 3])


def test_decimal_in_graph_roundtrips():
    """Decimal Props attach to graph entities and are readable back."""
    g = Graph()
    g.add_node(1, "n", properties={"price": Prop.decimal("19.99")})
    val = g.node("n").properties.get("price")
    assert val == Decimal("19.99")


def test_decimal_in_graph_from_int_then_read_back():
    g = Graph()
    g.add_node(1, "n", properties={"count": Prop.decimal(42)})
    val = g.node("n").properties.get("count")
    assert val == Decimal("42")


def test_decimal_in_graph_from_float_then_read_back():
    g = Graph()
    g.add_node(1, "n", properties={"ratio": Prop.decimal(1.5)})
    val = g.node("n").properties.get("ratio")
    assert val == Decimal("1.5")


def test_decimal_list_in_graph():
    """Lists of Decimal Props inherit a unified scale."""
    g = Graph()
    g.add_node(
        1,
        "n",
        properties={"prices": Prop.list([Prop.decimal("1.25"), Prop.decimal("2.50")])},
    )
    vals = g.node("n").properties.get("prices")
    assert np.array_equal(vals, [Decimal("1.25"), Decimal("2.50")])


def test_decimal_list_rejects_mixed_scales():
    """Mixing decimal scales in a list errors at unification time."""
    expect_unify_error(
        lambda: Prop.list([Prop.decimal("1.25"), Prop.decimal("2.5")]).dtype()
    )


def _as_list(value):
    return value.tolist() if hasattr(value, "tolist") else list(value)


@pytest.mark.parametrize(
    "value",
    [[1, "a"], ["a", 1], [1, 1.5], [[1], ["a"]], [1, True]],
)
def test_mixed_type_list_property_raises_instead_of_panicking(value):
    g = Graph()
    # a TypeError that names the two types, never a PanicException; the error keeps its
    # class through add_node rather than being flattened into a generic Exception
    with pytest.raises(TypeError, match="list elements have mixed types"):
        g.add_node(1, "n", properties={"mixed": value})
    with pytest.raises(TypeError, match="list elements have mixed types"):
        g.add_edge(1, "a", "b", properties={"mixed": value})
    with pytest.raises(TypeError, match="list elements have mixed types"):
        g.add_metadata({"mixed": value})
    # nothing was written by the failed calls
    assert g.count_nodes() == 0


@pytest.mark.parametrize(
    "value", [[1, 2, 3], [], ["a", "b"], [[1, 2], [3, 4]], [1.5, 2.5], [True, False]]
)
def test_uniform_list_property_still_loads(value):
    g = Graph()
    g.add_node(1, "n", properties={"lst": value})
    assert _as_list(g.node("n").properties.get("lst")) == value


_test_input = [
    (np.uint8, (1 << 8) - 1, PropType.u8()),
    (np.uint16, ((1 << 16) - 1), PropType.u16()),
    (np.uint32, ((1 << 32) - 1), PropType.u32()),
    (np.uint64, ((1 << 64) - 1), PropType.u64()),
    (np.int32, ((1 << 31) - 1), PropType.i32()),
    (np.int64, ((1 << 63) - 1), PropType.i64()),
    (np.float32, 0.0, PropType.f32()),
    (np.float64, 0.0, PropType.f64()),
]
_ids = [np_type.__name__ for (np_type, _, _) in _test_input]


@pytest.mark.parametrize("constructor, value, expected_type", _test_input, ids=_ids)
def test_numpy_typed_conversions(constructor, value, expected_type):
    g = Graph()
    g.add_node(1, 1, properties={"test": constructor(value)})

    assert g.node(1).properties.get("test") == value
    assert g.node(1).properties.get_dtype_of("test") == expected_type
