use crate::{db::api::view::BoxedIter, prelude::Prop, python::types::repr::Repr};
use num::cast::AsPrimitive;
use pyo3::prelude::*;
use raphtory_api::core::{
    entities::GID,
    storage::{arc_str::ArcStr, timeindex::EventTime},
};
use std::convert::identity;

pub(crate) trait MeanExt<V>: Iterator<Item = V>
where
    V: AsPrimitive<f64>,
{
    /// Adds up in `f64`, so a large total cannot wrap; an empty input gives NaN.
    fn mean(self) -> f64
    where
        Self: Sized,
    {
        let (count, sum) = self.fold((0usize, 0f64), |(count, sum), value| {
            (count + 1, sum + value.as_())
        });
        sum / count as f64
    }
}

impl<I: ?Sized + Iterator<Item = V>, V: AsPrimitive<f64>> MeanExt<V> for I {}

py_float_iterable!(
    /// A lazy iterable of floats.
    Float64Iterable, f64 => "float"
);
py_iterable_comp!(Float64Iterable, f64, Float64IterableCmp);

py_ordered_iterable!(
    /// A lazy iterable of node ids.
    GIDIterable, GID => "GID"
);
py_iterable_comp!(GIDIterable, GID, GIDIterableCmp);

py_iterable!(
    /// A lazy iterable of optional node ids.
    OptionGIDIterable, Option<GID> => "Optional[GID]"
);
py_iterable_comp!(OptionGIDIterable, Option<GID>, OptionGIDIterableCmp);
py_nested_ordered_iterable!(
    /// A lazy nested iterable of node ids, one inner iterable per outer element.
    NestedGIDIterable, GID, OptionGIDIterable => "GID"
);
py_iterable_comp!(NestedGIDIterable, GIDIterableCmp, NestedGIDIterableCmp);

py_iterable!(
    /// A lazy iterable of optional (source id, destination id) pairs.
    OptionGIDGIDIterable, Option<(GID, GID)> => "Optional[Tuple[GID, GID]]"
);
py_iterable_comp!(
    OptionGIDGIDIterable,
    Option<(GID, GID)>,
    OptionGIDGIDIterableCmp
);
py_ordered_iterable!(
    /// A lazy iterable of (source id, destination id) pairs.
    GIDGIDIterable, (GID, GID) => "Tuple[GID, GID]"
);
py_iterable_comp!(GIDGIDIterable, (GID, GID), GIDGIDIterableCmp);
py_nested_ordered_iterable!(
    /// A lazy nested iterable of (source id, destination id) pairs, one inner iterable per outer element.
    NestedGIDGIDIterable, (GID, GID), OptionGIDGIDIterable => "Tuple[GID, GID]"
);
py_iterable_comp!(
    NestedGIDGIDIterable,
    GIDGIDIterableCmp,
    NestedGIDGIDIterableCmp
);

py_iterable!(
    /// A lazy iterable of property values.
    PropIterable, Prop, Prop => "PropValue"
);
py_iterable_comp!(PropIterable, Prop, PropIterableCmp);

py_numeric_iterable!(
    /// A lazy iterable of integers.
    I64Iterable, i64 => "int"
);
py_iterable_comp!(I64Iterable, i64, I64IterableCmp);
py_nested_numeric_iterable!(
    /// A lazy nested iterable of integers, one inner iterable per outer element.
    NestedI64Iterable, i64, I64Iterable, OptionI64Iterable => "int"
);
py_iterable_comp!(NestedI64Iterable, I64IterableCmp, NestedI64IterableCmp);

py_iterable!(
    /// A lazy iterable of optional integers.
    OptionI64Iterable, Option<i64> => "Optional[int]"
);
_py_ord_max_min_methods!(OptionI64Iterable, Option<i64>, "int", identity);
py_iterable_comp!(OptionI64Iterable, Option<i64>, OptionI64IterableCmp);
py_iterable!(
    /// A lazy iterable of optional integers, as returned by the per-row min and max of a nested iterable.
    OptionOptionI64Iterable, Option<Option<i64>> => "Optional[int]"
);
_py_ord_max_min_methods!(OptionOptionI64Iterable, Option<i64>, "int", Option::flatten);
py_iterable_comp!(
    OptionOptionI64Iterable,
    Option<Option<i64>>,
    OptionOptionI64IterableCmp
);

py_nested_iterable!(
    /// A lazy nested iterable of optional integers, one inner iterable per outer element.
    NestedOptionI64Iterable, Option<i64> => "Optional[int]"
);
_py_nested_ord_max_min_methods!(
    NestedOptionI64Iterable,
    Option<i64>,
    OptionOptionI64Iterable,
    identity
);
py_iterable_comp!(
    NestedOptionI64Iterable,
    OptionI64IterableCmp,
    NestedOptionI64IterableCmp
);

py_ordered_iterable!(
    /// A lazy iterable of event times.
    EventTimeIterable, EventTime => "EventTime"
);
py_iterable_comp!(EventTimeIterable, EventTime, EventTimeIterableCmp);
py_nested_ordered_iterable!(
    /// A lazy nested iterable of event times, one inner iterable per outer element.
    NestedEventTimeIterable, EventTime, OptionEventTimeIterable => "EventTime"
);
py_iterable_comp!(
    NestedEventTimeIterable,
    EventTimeIterableCmp,
    NestedEventTimeIterableCmp
);
py_iterable!(
    /// A lazy iterable of optional event times.
    OptionEventTimeIterable, Option<EventTime> => "Optional[EventTime]"
);
_py_ord_max_min_methods!(
    OptionEventTimeIterable,
    Option<EventTime>,
    "EventTime",
    identity
);
py_iterable_comp!(
    OptionEventTimeIterable,
    Option<EventTime>,
    OptionEventTimeIterableCmp
);
py_iterable!(
    /// A lazy iterable of optional event times, as returned by the per-row min and max of a nested iterable.
    OptionOptionEventTimeIterable, Option<Option<EventTime>> => "Optional[EventTime]"
);
_py_ord_max_min_methods!(
    OptionOptionEventTimeIterable,
    Option<EventTime>,
    "EventTime",
    Option::flatten
);
py_iterable_comp!(
    OptionOptionEventTimeIterable,
    Option<Option<EventTime>>,
    OptionOptionEventTimeIterableCmp
);
py_nested_iterable!(
    /// A lazy nested iterable of optional event times, one inner iterable per outer element.
    NestedOptionEventTimeIterable, Option<EventTime> => "Optional[EventTime]"
);
_py_nested_ord_max_min_methods!(
    NestedOptionEventTimeIterable,
    Option<EventTime>,
    OptionOptionEventTimeIterable,
    identity
);
py_iterable_comp!(
    NestedOptionEventTimeIterable,
    OptionEventTimeIterableCmp,
    NestedOptionEventTimeIterableCmp
);
py_numeric_iterable!(
    /// A lazy iterable of non-negative integers, such as counts and event ids.
    UsizeIterable, usize => "int"
);
py_iterable_comp!(UsizeIterable, usize, UsizeIterableCmp);

py_iterable!(
    /// A lazy iterable of optional non-negative integers.
    OptionUsizeIterable, Option<usize> => "Optional[int]"
);
_py_ord_max_min_methods!(OptionUsizeIterable, Option<usize>, "int", identity);
py_iterable_comp!(OptionUsizeIterable, Option<usize>, OptionUsizeIterableCmp);
py_nested_numeric_iterable!(
    /// A lazy nested iterable of non-negative integers, one inner iterable per outer element.
    NestedUsizeIterable,
    usize,
    UsizeIterable,
    OptionUsizeIterable => "int"
);
py_iterable_comp!(
    NestedUsizeIterable,
    UsizeIterableCmp,
    NestedUsizeIterableCmp
);
py_iterable!(
    /// A lazy iterable of optional non-negative integers, as returned by the per-row min and max of a nested iterable.
    OptionOptionUsizeIterable, Option<Option<usize>> => "Optional[int]"
);
_py_ord_max_min_methods!(
    OptionOptionUsizeIterable,
    Option<usize>,
    "int",
    Option::flatten
);
py_iterable_comp!(
    OptionOptionUsizeIterable,
    Option<Option<usize>>,
    OptionOptionUsizeIterableCmp
);
py_nested_iterable!(
    /// A lazy nested iterable of optional non-negative integers, one inner iterable per outer element.
    NestedOptionUsizeIterable, Option<usize> => "Optional[int]"
);
_py_nested_ord_max_min_methods!(
    NestedOptionUsizeIterable,
    Option<usize>,
    OptionOptionUsizeIterable,
    identity
);
py_iterable_comp!(
    NestedOptionUsizeIterable,
    OptionUsizeIterableCmp,
    NestedOptionUsizeIterableCmp
);

py_iterable!(
    /// A lazy iterable of booleans.
    BoolIterable, bool => "bool"
);
py_iterable_comp!(BoolIterable, bool, BoolIterableCmp);
py_nested_iterable!(
    /// A lazy nested iterable of booleans, one inner iterable per outer element.
    NestedBoolIterable, bool => "bool"
);
py_iterable_comp!(NestedBoolIterable, BoolIterableCmp, NestedBoolIterableCmp);

py_iterable!(
    /// A lazy iterable of strings.
    StringIterable, String => "str"
);
py_iterable_comp!(StringIterable, String, StringIterableCmp);
py_iterable!(
    /// A lazy iterable of optional strings.
    OptionArcStringIterable, Option<ArcStr> => "Optional[str]"
);
py_iterable!(
    /// A lazy iterable of strings.
    ArcStringIterable, ArcStr => "str"
);
py_iterable_comp!(
    OptionArcStringIterable,
    Option<ArcStr>,
    OptionArcStringIterableCmp
);
py_nested_iterable!(
    /// A lazy nested iterable of optional strings, one inner iterable per outer element.
    NestedOptionArcStringIterable, Option<ArcStr> => "Optional[str]"
);
py_nested_iterable!(
    /// A lazy nested iterable of strings, one inner iterable per outer element.
    NestedArcStringIterable, ArcStr => "str"
);
py_iterable_comp!(
    NestedOptionArcStringIterable,
    OptionArcStringIterableCmp,
    NestedOptionArcStringIterableCmp
);
py_nested_iterable!(
    /// A lazy nested iterable of strings, one inner iterable per outer element.
    NestedStringIterable, String => "str"
);
py_iterable_comp!(
    NestedStringIterable,
    StringIterableCmp,
    NestedStringIterableCmp
);

py_iterable!(
    /// A lazy iterable of lists of strings.
    ArcStringVecIterable, Vec<ArcStr> => "list[str]"
);
py_iterable_comp!(ArcStringVecIterable, Vec<ArcStr>, ArcStringVecIterableCmp);
py_nested_iterable!(
    /// A lazy nested iterable of lists of strings, one inner iterable per outer element.
    NestedArcStringVecIterable, Vec<ArcStr> => "list[str]"
);
py_iterable_comp!(
    NestedArcStringVecIterable,
    ArcStringVecIterableCmp,
    NestedArcStringVecIterableCmp
);
