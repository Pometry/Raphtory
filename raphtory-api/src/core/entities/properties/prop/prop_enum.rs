use crate::core::{
    entities::{
        properties::prop::{
            check_for_unification, prop_array::*, prop_ref_enum::PropRef, ArrowRow, PropNum,
            PropType, PropTypeError, PropUnwrap,
        },
        GidRef,
    },
    storage::arc_str::ArcStr,
};
use arrow_array::{
    cast::AsArray,
    types::{
        Date32Type, Date64Type, Decimal128Type, DecimalType, Float32Type, Float64Type, Int32Type,
        Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
    },
    Array, ArrayRef, LargeListArray, StructArray,
};
use arrow_schema::{DataType, Field, FieldRef, Fields, TimeUnit, DECIMAL128_MAX_PRECISION};
use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDateTime, Utc};
use indexmap::IndexMap;
use itertools::Itertools;
use num_traits::{Bounded, Float, FromPrimitive, PrimInt, ToPrimitive, Zero};
use ordered_float::OrderedFloat;
use rustc_hash::{FxBuildHasher, FxHashMap};
use serde::{
    de,
    de::{MapAccess, SeqAccess, Visitor},
    ser::{Error, SerializeMap, SerializeSeq},
    Deserialize, Deserializer, Serialize, Serializer,
};
use serde_arrow::ArrayBuilder;
use std::{
    cmp::Ordering,
    collections::HashMap,
    fmt,
    fmt::{Display, Formatter},
    hash::{DefaultHasher, Hash, Hasher},
    num::Wrapping,
    ops::{Add, Div, Mul, Sub},
    sync::Arc,
};
use thiserror::Error;

// Equivalent to parquet decimal(38, 0).
pub const DECIMAL_MAX: i128 = 99999999999999999999999999999999999999i128;

/// Insertion-ordered map used for `Prop::Map` values, so map properties keep a
/// deterministic key order through serialization round-trips.
pub type PropMap = IndexMap<ArcStr, Prop, FxBuildHasher>;

#[derive(Error, Debug)]
#[error("Decimal {0} too large.")]
pub struct InvalidBigDecimal(BigDecimal);

#[derive(Debug, PartialEq, Clone, Serialize)]
#[serde(transparent)]
pub struct PropUntagged(#[serde(with = "PropUntaggedDef")] pub Prop);

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
#[serde(remote = "Prop")]
enum PropUntaggedDef {
    Str(ArcStr),
    U8(u8),
    U16(u16),
    I32(i32),
    I64(i64),
    U32(u32),
    U64(u64),
    F64(f64),
    F32(f32),
    Bool(bool),
    List(PropArray),
    Map(Arc<PropMap>),
    NDTime(NaiveDateTime),
    DTime(DateTime<Utc>),
    Decimal(BigDecimal),
}

impl From<Prop> for PropUntagged {
    fn from(p: Prop) -> Self {
        PropUntagged(p)
    }
}

impl From<PropUntagged> for Prop {
    fn from(p: PropUntagged) -> Self {
        p.0
    }
}

impl<'de> Deserialize<'de> for PropUntagged {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum PropUntaggedHelper {
            Bool(bool),
            U8(u8),
            U16(u16),
            U32(u32),
            U64(u64),
            I32(i32),
            I64(i64),
            F64(f64),
            F32(f32),
            Str(ArcStr),
            List(Vec<PropUntagged>), // recursively uses PropUntagged
            Map(IndexMap<ArcStr, PropUntagged, FxBuildHasher>), // recursively uses PropUntagged
            NDTime(NaiveDateTime),
            DTime(DateTime<Utc>),
            Decimal(BigDecimal),
        }

        let helper = PropUntaggedHelper::deserialize(deserializer)?;
        let prop = match helper {
            PropUntaggedHelper::Bool(v) => Prop::Bool(v),
            PropUntaggedHelper::U8(v) => Prop::U8(v),
            PropUntaggedHelper::U16(v) => Prop::U16(v),
            PropUntaggedHelper::U32(v) => Prop::U32(v),
            PropUntaggedHelper::U64(v) => Prop::U64(v),
            PropUntaggedHelper::I32(v) => Prop::I32(v),
            PropUntaggedHelper::I64(v) => Prop::I64(v),
            PropUntaggedHelper::F64(v) => Prop::F64(v),
            PropUntaggedHelper::F32(v) => Prop::F32(v),
            PropUntaggedHelper::Str(v) => Prop::Str(v),
            PropUntaggedHelper::List(v) => Prop::list(v).map_err(de::Error::custom)?,
            PropUntaggedHelper::Map(v) => {
                Prop::Map(Arc::new(v.into_iter().map(|(k, p)| (k, p.0)).collect()))
            }
            PropUntaggedHelper::NDTime(v) => Prop::NDTime(v),
            PropUntaggedHelper::DTime(v) => Prop::DTime(v),
            PropUntaggedHelper::Decimal(v) => Prop::Decimal(v),
        };
        Ok(PropUntagged(prop))
    }
}

impl PartialEq<Prop> for PropUntagged {
    fn eq(&self, other: &Prop) -> bool {
        self.0
            .clone()
            .cast(other.dtype())
            .is_some_and(|p| p == *other)
    }
}

/// Preserves the exact numeric width reported by the deserializer, unlike untagged
/// deserialization which coerces (e.g. f32 -> f64) and narrows in-range integers.
#[derive(Debug, Clone, PartialEq)]
pub struct PropExact(pub Prop);

impl From<PropExact> for Prop {
    fn from(p: PropExact) -> Self {
        p.0
    }
}

impl Serialize for PropExact {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        SerdeArrowProp(&self.0).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PropExact {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct PropVisitor;

        impl<'de> Visitor<'de> for PropVisitor {
            type Value = Prop;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a property value")
            }

            fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Prop, E> {
                Ok(Prop::Bool(v))
            }
            fn visit_u8<E: serde::de::Error>(self, v: u8) -> Result<Prop, E> {
                Ok(Prop::U8(v))
            }
            fn visit_u16<E: serde::de::Error>(self, v: u16) -> Result<Prop, E> {
                Ok(Prop::U16(v))
            }
            fn visit_u32<E: serde::de::Error>(self, v: u32) -> Result<Prop, E> {
                Ok(Prop::U32(v))
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Prop, E> {
                Ok(Prop::U64(v))
            }
            fn visit_i8<E: serde::de::Error>(self, v: i8) -> Result<Prop, E> {
                Ok(Prop::I32(v as i32))
            }
            fn visit_i16<E: serde::de::Error>(self, v: i16) -> Result<Prop, E> {
                Ok(Prop::I32(v as i32))
            }
            fn visit_i32<E: serde::de::Error>(self, v: i32) -> Result<Prop, E> {
                Ok(Prop::I32(v))
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Prop, E> {
                Ok(Prop::I64(v))
            }
            fn visit_f32<E: serde::de::Error>(self, v: f32) -> Result<Prop, E> {
                Ok(Prop::F32(v))
            }
            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Prop, E> {
                Ok(Prop::F64(v))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Prop, E> {
                Ok(Prop::Str(v.into()))
            }
            fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Prop, E> {
                Ok(Prop::Str(v.into()))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Prop, A::Error> {
                let mut values: Vec<Prop> = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(v) = seq.next_element::<PropExact>()? {
                    values.push(v.0);
                }
                Prop::list(values).map_err(de::Error::custom)
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Prop, A::Error> {
                let mut values = PropMap::default();
                while let Some((k, v)) = map.next_entry::<ArcStr, PropExact>()? {
                    values.insert(k, v.0);
                }
                Ok(Prop::Map(Arc::new(values)))
            }
        }

        deserializer.deserialize_any(PropVisitor).map(PropExact)
    }
}

/// Denotes the types of properties allowed to be stored in the graph.
#[derive(Debug, Serialize, Deserialize, PartialEq, Clone, derive_more::From)]
pub enum Prop {
    Str(ArcStr),
    U8(u8),
    U16(u16),
    I32(i32),
    I64(i64),
    U32(u32),
    U64(u64),
    F64(f64),
    F32(f32),
    Bool(bool),
    List(PropArray),
    Map(Arc<PropMap>),
    NDTime(NaiveDateTime),
    DTime(DateTime<Utc>),
    Decimal(BigDecimal),
}

impl From<usize> for Prop {
    fn from(value: usize) -> Self {
        Prop::U64(value as u64)
    }
}

impl From<GidRef<'_>> for Prop {
    fn from(value: GidRef<'_>) -> Self {
        match value {
            GidRef::U64(n) => Prop::U64(n),
            GidRef::Str(s) => Prop::str(s),
        }
    }
}

impl<'a> From<PropRef<'a>> for Prop {
    fn from(value: PropRef<'a>) -> Self {
        match value {
            PropRef::Str(s) => Prop::Str(s.into()),
            PropRef::Num(n) => match n {
                PropNum::U8(u) => Prop::U8(u),
                PropNum::U16(u) => Prop::U16(u),
                PropNum::I32(i) => Prop::I32(i),
                PropNum::I64(i) => Prop::I64(i),
                PropNum::U32(u) => Prop::U32(u),
                PropNum::U64(u) => Prop::U64(u),
                PropNum::F32(f) => Prop::F32(f),
                PropNum::F64(f) => Prop::F64(f),
            },
            PropRef::Bool(b) => Prop::Bool(b),
            PropRef::List(v) => Prop::List(v.as_ref().clone()),
            PropRef::Map(m) => m
                .into_prop()
                .unwrap_or_else(|| Prop::Map(Arc::new(Default::default()))),
            PropRef::NDTime(dt) => Prop::NDTime(dt),
            PropRef::DTime(dt) => Prop::DTime(dt),
            PropRef::Decimal { num, scale } => {
                Prop::Decimal(BigDecimal::from_bigint(num.into(), scale as i64))
            }
        }
    }
}

impl From<OrderedFloat<f32>> for Prop {
    fn from(value: OrderedFloat<f32>) -> Self {
        Prop::F32(value.0)
    }
}

impl From<OrderedFloat<f64>> for Prop {
    fn from(value: OrderedFloat<f64>) -> Self {
        Prop::F64(value.0)
    }
}

impl Hash for Prop {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Prop::Str(s) => s.hash(state),
            Prop::U8(u) => u.hash(state),
            Prop::U16(u) => u.hash(state),
            Prop::I32(i) => i.hash(state),
            Prop::I64(i) => i.hash(state),
            Prop::U32(u) => u.hash(state),
            Prop::U64(u) => u.hash(state),
            Prop::F32(f) => {
                // 0.0 and -0.0 are equal but have different bits, so coerce them to the same hash.
                let bits = if *f == 0.0 { 0.0f32 } else { *f }.to_bits();
                bits.hash(state);
            }
            Prop::F64(f) => {
                // 0.0 and -0.0 are equal but have different bits, so coerce them to the same hash.
                let bits = if *f == 0.0 { 0.0f64 } else { *f }.to_bits();
                bits.hash(state);
            }
            Prop::Bool(b) => b.hash(state),
            Prop::NDTime(dt) => dt.hash(state),
            Prop::DTime(dt) => dt.hash(state),
            Prop::List(v) => {
                for prop in v.iter() {
                    prop.hash(state);
                }
            }
            Prop::Map(m) => {
                // Based on python set hash
                let mut hash = Wrapping(1927868237u64);
                hash *= (m.len() as u64).wrapping_add(1);
                for v in m.iter() {
                    let mut inner_hasher = DefaultHasher::new();
                    v.hash(&mut inner_hasher);
                    let inner_hash = Wrapping(inner_hasher.finish());
                    hash ^= (inner_hash ^ (inner_hash << 16) ^ Wrapping(89869747u64))
                        * Wrapping(3644798167u64);
                }
                hash ^= (hash >> 11) ^ (hash >> 25);
                hash *= 69069;
                hash += 907133923;
                state.write_u64(hash.0);
            }
            Prop::Decimal(d) => d.hash(state),
        }
    }
}

impl Eq for Prop {}

impl PartialOrd for Prop {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Prop::Str(a), Prop::Str(b)) => a.partial_cmp(b),
            (Prop::U8(a), Prop::U8(b)) => a.partial_cmp(b),
            (Prop::U16(a), Prop::U16(b)) => a.partial_cmp(b),
            (Prop::I32(a), Prop::I32(b)) => a.partial_cmp(b),
            (Prop::I64(a), Prop::I64(b)) => a.partial_cmp(b),
            (Prop::U32(a), Prop::U32(b)) => a.partial_cmp(b),
            (Prop::U64(a), Prop::U64(b)) => a.partial_cmp(b),
            (Prop::F32(a), Prop::F32(b)) => a.partial_cmp(b),
            (Prop::F64(a), Prop::F64(b)) => a.partial_cmp(b),
            (Prop::Bool(a), Prop::Bool(b)) => a.partial_cmp(b),
            (Prop::NDTime(a), Prop::NDTime(b)) => a.partial_cmp(b),
            (Prop::DTime(a), Prop::DTime(b)) => a.partial_cmp(b),
            (Prop::List(a), Prop::List(b)) => a.partial_cmp(b),
            (Prop::Decimal(a), Prop::Decimal(b)) => a.partial_cmp(b),
            _ => None,
        }
    }
}

pub struct SerdeArrowProp<'a>(pub &'a Prop);

#[derive(Clone, Copy, Debug)]
pub struct SerdeArrowList<'a>(pub &'a PropArray);

#[derive(Clone, Copy, Debug)]
pub struct SerdeArrowArray<'a>(pub &'a ArrayRef);

#[derive(Clone, Copy)]
pub struct SerdeArrowMap<'a>(pub &'a PropMap);

#[derive(Clone, Copy, Serialize)]
pub struct SerdeRow<P: Serialize> {
    value: Option<P>,
}

impl<P: Serialize> From<Option<P>> for SerdeRow<P> {
    fn from(value: Option<P>) -> Self {
        Self { value }
    }
}

impl<'a> Serialize for SerdeArrowList<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match &self.0 {
            PropArray::Vec(list) => {
                let mut state = serializer.serialize_seq(Some(self.0.len()))?;

                for prop in list.iter() {
                    state.serialize_element(&SerdeArrowProp(prop))?;
                }

                state.end()
            }
            PropArray::Array(array) => SerdeArrowArray(array).serialize(serializer),
        }
    }
}

impl<'a> Serialize for SerdeArrowMap<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_map(Some(self.0.len()))?;
        for (k, v) in self.0.iter() {
            state.serialize_entry(k, &SerdeArrowProp(v))?;
        }
        state.end()
    }
}

impl<'a> Serialize for SerdeArrowProp<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self.0 {
            Prop::I32(i) => serializer.serialize_i32(*i),
            Prop::I64(i) => serializer.serialize_i64(*i),
            Prop::F32(f) => serializer.serialize_f32(*f),
            Prop::F64(f) => serializer.serialize_f64(*f),
            Prop::U8(u) => serializer.serialize_u8(*u),
            Prop::U16(u) => serializer.serialize_u16(*u),
            Prop::U32(u) => serializer.serialize_u32(*u),
            Prop::U64(u) => serializer.serialize_u64(*u),
            Prop::Str(s) => serializer.serialize_str(s),
            Prop::Bool(b) => serializer.serialize_bool(*b),
            Prop::DTime(dt) => serializer.serialize_i64(dt.timestamp_millis()),
            Prop::NDTime(dt) => serializer.serialize_i64(dt.and_utc().timestamp_millis()),
            Prop::List(l) => SerdeArrowList(l).serialize(serializer),
            Prop::Map(m) => SerdeArrowMap(m).serialize(serializer),
            Prop::Decimal(dec) => {
                // Serialize BigDecimal as string manually to match
                // the Arrow Decimal128 format.
                let (num, scale) = dec.as_bigint_and_scale();

                let num_i128 = num.to_i128().ok_or_else(|| {
                    serde::ser::Error::custom(format!(
                        "decimal value {dec} is out of range for i128 representation"
                    ))
                })?;

                let num_formatted =
                    Decimal128Type::format_decimal(num_i128, DECIMAL128_MAX_PRECISION, scale as i8);

                serializer.serialize_str(&num_formatted)
            }
        }
    }
}

impl<'a> Serialize for SerdeArrowArray<'a> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let dtype = self.0.data_type();
        let len = self.0.len();
        let mut state = serializer.serialize_seq(Some(len))?;

        match dtype {
            DataType::Boolean => {
                for v in self.0.as_boolean().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Int32 => {
                for v in self.0.as_primitive::<Int32Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Int64 => {
                for v in self.0.as_primitive::<Int64Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::UInt8 => {
                for v in self.0.as_primitive::<UInt8Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::UInt16 => {
                for v in self.0.as_primitive::<UInt16Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::UInt32 => {
                for v in self.0.as_primitive::<UInt32Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::UInt64 => {
                for v in self.0.as_primitive::<UInt64Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Float32 => {
                for v in self.0.as_primitive::<Float32Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Float64 => {
                for v in self.0.as_primitive::<Float64Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Timestamp(unit, _) => match unit {
                TimeUnit::Second => {
                    for v in self.0.as_primitive::<TimestampSecondType>().iter() {
                        state.serialize_element(&v)?;
                    }
                }
                TimeUnit::Millisecond => {
                    for v in self.0.as_primitive::<TimestampMillisecondType>().iter() {
                        state.serialize_element(&v)?;
                    }
                }
                TimeUnit::Microsecond => {
                    for v in self.0.as_primitive::<TimestampMicrosecondType>().iter() {
                        state.serialize_element(&v)?;
                    }
                }
                TimeUnit::Nanosecond => {
                    for v in self.0.as_primitive::<TimestampNanosecondType>().iter() {
                        state.serialize_element(&v)?;
                    }
                }
            },
            DataType::Date32 => {
                for v in self.0.as_primitive::<Date32Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Date64 => {
                for v in self.0.as_primitive::<Date64Type>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Utf8 => {
                for v in self.0.as_string::<i32>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::LargeUtf8 => {
                for v in self.0.as_string::<i64>().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Utf8View => {
                for v in self.0.as_string_view().iter() {
                    state.serialize_element(&v)?;
                }
            }
            DataType::Decimal128(precision, scale) => {
                for v in self.0.as_primitive::<Decimal128Type>().iter() {
                    // i128 is not supported directly by serde_arrow,
                    // so we format as string manually.
                    let element = v.map(|v| Decimal128Type::format_decimal(v, *precision, *scale));

                    state.serialize_element(&element)?
                }
            }
            DataType::Struct(_) => {
                let struct_array = self.0.as_struct();
                match struct_array.nulls() {
                    None => {
                        for i in 0..struct_array.len() {
                            state.serialize_element(&ArrowRow::new(struct_array, i))?;
                        }
                    }
                    Some(nulls) => {
                        for (i, is_valid) in nulls.iter().enumerate() {
                            state.serialize_element(
                                &is_valid.then_some(ArrowRow::new(struct_array, i)),
                            )?;
                        }
                    }
                }
            }
            DataType::List(_) => {
                let list = self.0.as_list::<i32>();
                for array in list.iter() {
                    state.serialize_element(&array.as_ref().map(SerdeArrowArray))?;
                }
            }
            DataType::LargeList(_) => {
                let list = self.0.as_list::<i64>();
                for array in list.iter() {
                    state.serialize_element(&array.as_ref().map(SerdeArrowArray))?;
                }
            }
            DataType::Null => {
                for _ in 0..self.0.len() {
                    state.serialize_element(&None::<()>)?;
                }
            }
            dtype => Err(Error::custom(format!("unsuported data type {dtype:?}")))?,
        }
        state.end()
    }
}

/// The unscaled value and the scale of a decimal as it is stored, or an error for one that
/// cannot be stored.
pub(crate) fn decimal_parts(bd: &BigDecimal) -> Result<(i128, i8), InvalidBigDecimal> {
    let (num, scale) = bd.as_bigint_and_exponent();
    // storage is Arrow Decimal128(38, scale): fitting in an i128 is not enough, as that holds
    // 39 digits. A negative scale is a positive exponent.
    num.to_i128()
        .filter(|num| num.unsigned_abs() <= DECIMAL_MAX as u128)
        .zip(i8::try_from(scale).ok().filter(|scale| *scale <= 38))
        .ok_or_else(|| InvalidBigDecimal(bd.clone()))
}

/// The result of upper/lower bound casting
pub enum CastBound {
    /// The value is exactly equivalent to the input numerically
    Exact(Prop),
    /// The value was clamped to the maximum of the target type
    ClampedMax(Prop),
    /// The value was clamped to the minimum of the target type
    ClampedMin(Prop),
    /// The value was in range for the target type but rounded (up or down depending on the method)
    Rounded(Prop),
}

impl Prop {
    /// cast to T or return self on failure
    fn cast_num_inner<T>(self) -> Result<T, Prop>
    where
        T: FromPrimitive + Bounded,
    {
        match self {
            Prop::U8(v) => T::from_u8(v).ok_or(Prop::U8(v)),
            Prop::U16(v) => T::from_u16(v).ok_or(Prop::U16(v)),
            Prop::I32(v) => T::from_i32(v).ok_or(Prop::I32(v)),
            Prop::I64(v) => T::from_i64(v).ok_or(Prop::I64(v)),
            Prop::U32(v) => T::from_u32(v).ok_or(Prop::U32(v)),
            Prop::U64(v) => T::from_u64(v).ok_or(Prop::U64(v)),
            Prop::F32(v) => T::from_f32(v).ok_or(Prop::F32(v)),
            Prop::F64(v) => T::from_f64(v).ok_or(Prop::F64(v)),
            _ => Err(self),
        }
    }
    // auxiliary function to help with numerical conversion
    pub fn cast_num<T>(self) -> Option<T>
    where
        T: FromPrimitive + Bounded,
    {
        self.cast_num_inner().ok()
    }

    /// convert prop into another prop type (primarily for numerical conversions)
    pub fn cast(self, prop_type: PropType) -> Option<Prop> {
        self.try_cast(prop_type).ok()
    }

    /// next numerically larger value of the same type, saturating (None if not numeric)
    pub fn next_up(self) -> Option<Prop> {
        match self {
            Prop::U8(v) => Some(Prop::U8(v.saturating_add(1))),
            Prop::U16(v) => Some(Prop::U16(v.saturating_add(1))),
            Prop::I32(v) => Some(Prop::I32(v.saturating_add(1))),
            Prop::I64(v) => Some(Prop::I64(v.saturating_add(1))),
            Prop::U32(v) => Some(Prop::U32(v.saturating_add(1))),
            Prop::U64(v) => Some(Prop::U64(v.saturating_add(1))),
            Prop::F64(v) => Some(Prop::F64(v.next_up())),
            Prop::F32(v) => Some(Prop::F32(v.next_up())),
            Prop::Decimal(v) => {
                let (v, scale) = v.into_bigint_and_scale();
                Some(Prop::Decimal(BigDecimal::from_bigint(v + 1, scale)))
            }
            _ => None,
        }
    }

    /// next numerically smaller value of the same type, saturating (None if not numeric)
    pub fn next_down(self) -> Option<Prop> {
        match self {
            Prop::U8(v) => Some(Prop::U8(v.saturating_sub(1))),
            Prop::U16(v) => Some(Prop::U16(v.saturating_sub(1))),
            Prop::I32(v) => Some(Prop::I32(v.saturating_sub(1))),
            Prop::I64(v) => Some(Prop::I64(v.saturating_sub(1))),
            Prop::U32(v) => Some(Prop::U32(v.saturating_sub(1))),
            Prop::U64(v) => Some(Prop::U64(v.saturating_sub(1))),
            Prop::F64(v) => Some(Prop::F64(v.next_down())),
            Prop::F32(v) => Some(Prop::F32(v.next_down())),
            Prop::Decimal(v) => {
                let (v, scale) = v.into_bigint_and_scale();
                Some(Prop::Decimal(BigDecimal::from_bigint(v - 1, scale)))
            }
            _ => None,
        }
    }

    /// cast prop to given type, converting numeric values only if no rounding takes place
    pub fn cast_exact(self, prop_type: &PropType) -> Option<Prop> {
        fn cast_int_exact<T: num_traits::PrimInt + FromPrimitive + Into<BigDecimal>>(
            v: T,
            prop_type: &PropType,
        ) -> Option<Prop> {
            match prop_type {
                PropType::U8 => Some(Prop::U8(v.to_u8()?)),
                PropType::U16 => Some(Prop::U16(v.to_u16()?)),
                PropType::I32 => Some(Prop::I32(v.to_i32()?)),
                PropType::I64 => Some(Prop::I64(v.to_i64()?)),
                PropType::U32 => Some(Prop::U32(v.to_u32()?)),
                PropType::U64 => Some(Prop::U64(v.to_u64()?)),
                PropType::F32 => {
                    let converted = v.to_f32()?;
                    let roundtrip = T::from_f32(converted)?;
                    if roundtrip == v {
                        Some(Prop::F32(converted))
                    } else {
                        None
                    }
                }
                PropType::F64 => {
                    let converted = v.to_f64()?;
                    let roundtrip = T::from_f64(converted)?;
                    if roundtrip == v {
                        Some(Prop::F64(converted))
                    } else {
                        None
                    }
                }
                PropType::Decimal { .. } => Some(Prop::Decimal(v.into())),
                _ => None,
            }
        }

        fn cast_float_exact<T: Float>(v: T, prop_type: &PropType) -> Option<Prop>
        where
            BigDecimal: TryFrom<T>,
        {
            if prop_type.is_int() {
                if !v.fract().is_zero() {
                    return None;
                }
            }
            match prop_type {
                PropType::U8 => Some(Prop::U8(v.to_u8()?)),
                PropType::U16 => Some(Prop::U16(v.to_u16()?)),
                PropType::I32 => Some(Prop::I32(v.to_i32()?)),
                PropType::I64 => Some(Prop::I64(v.to_i64()?)),
                PropType::U32 => Some(Prop::U32(v.to_u32()?)),
                PropType::U64 => Some(Prop::U64(v.to_u64()?)),
                PropType::F32 => {
                    let converted = v.to_f32()?;
                    let roundtrip = T::from(converted)?;
                    if roundtrip == v {
                        Some(Prop::F32(converted))
                    } else {
                        None
                    }
                }
                PropType::F64 => Some(Prop::F64(v.to_f64()?)),
                PropType::Decimal { .. } => Some(Prop::Decimal(BigDecimal::try_from(v).ok()?)),
                _ => None,
            }
        }
        match self {
            Prop::Str(_) => matches!(prop_type, PropType::Str).then_some(self),
            Prop::U8(v) => cast_int_exact(v, prop_type),
            Prop::U16(v) => cast_int_exact(v, prop_type),
            Prop::I32(v) => cast_int_exact(v, prop_type),
            Prop::I64(v) => cast_int_exact(v, prop_type),
            Prop::U32(v) => cast_int_exact(v, prop_type),
            Prop::U64(v) => cast_int_exact(v, prop_type),
            Prop::F64(v) => cast_float_exact(v, prop_type),
            Prop::F32(v) => cast_float_exact(v, prop_type),
            Prop::Decimal(v) => match prop_type {
                PropType::U8 => {
                    let converted = v.to_u8()?;
                    (v.fractional_digit_count() <= 0).then_some(Prop::U8(converted))
                }
                PropType::U16 => {
                    let converted = v.to_u16()?;
                    (v.fractional_digit_count() <= 0).then_some(Prop::U16(converted))
                }
                PropType::I32 => {
                    let converted = v.to_i32()?;
                    (v.fractional_digit_count() <= 0).then_some(Prop::I32(converted))
                }
                PropType::I64 => {
                    let converted = v.to_i64()?;
                    (v.fractional_digit_count() <= 0).then_some(Prop::I64(converted))
                }
                PropType::U32 => {
                    let converted = v.to_u32()?;
                    (v.fractional_digit_count() <= 0).then_some(Prop::U32(converted))
                }
                PropType::U64 => {
                    let converted = v.to_u64()?;
                    (v.fractional_digit_count() <= 0).then_some(Prop::U64(converted))
                }
                PropType::F32 => {
                    let converted = v.to_f32()?;
                    let roundtrip = BigDecimal::from_f32(converted)?;
                    (v == roundtrip).then_some(Prop::F32(converted))
                }
                PropType::F64 => {
                    let converted = v.to_f64()?;
                    let roundtrip = BigDecimal::from_f64(converted)?;
                    (v == roundtrip).then_some(Prop::F64(converted))
                }
                PropType::Decimal { .. } => Some(Prop::Decimal(v)),
                _ => None,
            },
            Prop::Bool(_) => matches!(prop_type, PropType::Bool).then_some(self),
            Prop::List(_) => check_for_unification(prop_type, &self.dtype())
                .unwrap_or(true)
                .then_some(self),
            Prop::Map(_) => check_for_unification(prop_type, &self.dtype())
                .unwrap_or(true)
                .then_some(self),
            Prop::NDTime(_) => matches!(prop_type, PropType::NDTime).then_some(self),
            Prop::DTime(_) => matches!(prop_type, PropType::DTime).then_some(self),
        }
    }

    /// convert `Prop` into another type, numeric values that are larger than the maximum value for the target
    /// type are clamped. Any rounding will always round up. Returns `Some(CastBound)` if the value
    /// was cast successfully. If the value was smaller than the minimum target value or
    /// not numeric, `None`.
    pub fn cast_bound(self, prop_type: &PropType, round_up: bool) -> Option<CastBound> {
        let max_value = prop_type.max_value()?; // maximum representable value for output type
        if self.compare(&max_value)?.is_gt() {
            // clamp to maximum value for output
            return Some(CastBound::ClampedMax(max_value));
        }
        let min_value = prop_type.min_value()?;
        if self.compare(&min_value)?.is_lt() {
            return Some(CastBound::ClampedMin(min_value));
        }
        fn cast_int_bound<T: num_traits::PrimInt + FromPrimitive + Into<BigDecimal>>(
            v: T,
            prop_type: &PropType,
            round_up: bool,
        ) -> Option<CastBound> {
            match prop_type {
                PropType::U8 => Some(CastBound::Exact(Prop::U8(
                    v.to_u8().expect("should be in bounds"),
                ))),
                PropType::U16 => Some(CastBound::Exact(Prop::U16(
                    v.to_u16().expect("should be in bounds"),
                ))),
                PropType::I32 => Some(CastBound::Exact(Prop::I32(
                    v.to_i32().expect("should be in bounds"),
                ))),
                PropType::I64 => Some(CastBound::Exact(Prop::I64(
                    v.to_i64().expect("should be in bounds"),
                ))),
                PropType::U32 => Some(CastBound::Exact(Prop::U32(
                    v.to_u32().expect("should be in bounds"),
                ))),
                PropType::U64 => Some(CastBound::Exact(Prop::U64(
                    v.to_u64().expect("should be in bounds"),
                ))),
                PropType::F32 => {
                    let converted = v.to_f32()?;

                    let roundtrip_error = match T::from_f32(converted) {
                        Some(roundtrip) => roundtrip.cmp(&v),
                        None => {
                            if converted < 0.0 {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            }
                        }
                    };
                    match roundtrip_error {
                        Ordering::Less => {
                            if round_up {
                                Some(CastBound::Rounded(Prop::F32(converted.next_up())))
                            } else {
                                Some(CastBound::Rounded(Prop::F32(converted)))
                            }
                        }
                        Ordering::Equal => Some(CastBound::Exact(Prop::F32(converted))),
                        Ordering::Greater => {
                            if round_up {
                                Some(CastBound::Rounded(Prop::F32(converted)))
                            } else {
                                Some(CastBound::Rounded(Prop::F32(converted.next_down())))
                            }
                        }
                    }
                }
                PropType::F64 => {
                    let converted = v.to_f64()?;
                    let roundtrip_error = match T::from_f64(converted) {
                        Some(roundtrip) => roundtrip.cmp(&v),
                        None => {
                            if converted < 0.0 {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            }
                        }
                    };
                    match roundtrip_error {
                        Ordering::Less => {
                            if round_up {
                                Some(CastBound::Rounded(Prop::F64(converted.next_up())))
                            } else {
                                Some(CastBound::Rounded(Prop::F64(converted)))
                            }
                        }
                        Ordering::Equal => Some(CastBound::Exact(Prop::F64(converted))),
                        Ordering::Greater => {
                            if round_up {
                                Some(CastBound::Rounded(Prop::F64(converted)))
                            } else {
                                Some(CastBound::Rounded(Prop::F64(converted.next_down())))
                            }
                        }
                    }
                }
                PropType::Decimal { .. } => Some(CastBound::Exact(Prop::Decimal(v.into()))),
                _ => None,
            }
        }

        fn cast_float_bound<T: Float>(
            v: T,
            prop_type: &PropType,
            round_up: bool,
        ) -> Option<CastBound>
        where
            BigDecimal: TryFrom<T>,
        {
            let (roundtrip, value) = match prop_type {
                PropType::U8 => {
                    let int = v.to_u8()?;
                    let roundtrip = T::from(int)?;
                    (roundtrip, Prop::U8(int))
                }
                PropType::U16 => {
                    let int = v.to_u16()?;
                    let roundtrip = T::from(int)?;
                    (roundtrip, Prop::U16(int))
                }
                PropType::I32 => {
                    let int = v.to_i32()?;
                    let roundtrip = T::from(int)?;
                    (roundtrip, Prop::I32(int))
                }
                PropType::I64 => {
                    let int = v.to_i64()?;
                    let roundtrip = T::from(int)?;
                    (roundtrip, Prop::I64(int))
                }
                PropType::U32 => {
                    let int = v.to_u32()?;
                    let roundtrip = T::from(int)?;
                    (roundtrip, Prop::U32(int))
                }
                PropType::U64 => {
                    let int = v.to_u64()?;
                    let roundtrip = T::from(int)?;
                    (roundtrip, Prop::U64(int))
                }
                PropType::F32 => {
                    let converted = v.to_f32()?;
                    let roundtrip = T::from(converted)?;
                    (roundtrip, Prop::F32(converted))
                }
                PropType::F64 => {
                    let converted = v.to_f64()?;
                    let roundtrip = T::from(converted)?;
                    (roundtrip, Prop::F64(converted))
                }
                PropType::Decimal { .. } => {
                    let decimal = BigDecimal::try_from(v).ok()?;
                    let roundtrip = T::from(decimal.clone())?;
                    (roundtrip, Prop::Decimal(decimal))
                }
                _ => return None,
            };
            if round_up {
                let cast = match v.partial_cmp(&roundtrip)? {
                    Ordering::Less => CastBound::Rounded(value),
                    Ordering::Equal => CastBound::Exact(value),
                    Ordering::Greater => CastBound::Rounded(value.next_up()?),
                };
                Some(cast)
            } else {
                let cast = match v.partial_cmp(&roundtrip)? {
                    Ordering::Less => CastBound::Rounded(value.next_down()?),
                    Ordering::Equal => CastBound::Exact(value),
                    Ordering::Greater => CastBound::Rounded(value),
                };
                Some(cast)
            }
        }

        match self {
            Prop::U8(v) => cast_int_bound(v, prop_type, round_up),
            Prop::U16(v) => cast_int_bound(v, prop_type, round_up),
            Prop::I32(v) => cast_int_bound(v, prop_type, round_up),
            Prop::I64(v) => cast_int_bound(v, prop_type, round_up),
            Prop::U32(v) => cast_int_bound(v, prop_type, round_up),
            Prop::U64(v) => cast_int_bound(v, prop_type, round_up),
            Prop::F64(v) => cast_float_bound(v, prop_type, round_up),
            Prop::F32(v) => cast_float_bound(v, prop_type, round_up),
            Prop::Decimal(v) => {
                let (roundtrip, value) = match prop_type {
                    PropType::U8 => {
                        let value = v.to_u8()?;
                        (BigDecimal::from_u8(value)?, Prop::U8(value))
                    }
                    PropType::U16 => {
                        let value = v.to_u16()?;
                        (BigDecimal::from_u16(value)?, Prop::U16(value))
                    }
                    PropType::I32 => {
                        let value = v.to_i32()?;
                        (BigDecimal::from_i32(value)?, Prop::I32(value))
                    }
                    PropType::I64 => {
                        let value = v.to_i64()?;
                        (BigDecimal::from_i64(value)?, Prop::I64(value))
                    }
                    PropType::U32 => {
                        let value = v.to_u32()?;
                        (BigDecimal::from_u32(value)?, Prop::U32(value))
                    }
                    PropType::U64 => {
                        let value = v.to_u64()?;
                        (BigDecimal::from_u64(value)?, Prop::U64(value))
                    }
                    PropType::F32 => {
                        let value = v.to_f32()?;
                        (BigDecimal::from_f32(value)?, Prop::F32(value))
                    }
                    PropType::F64 => {
                        let value = v.to_f64()?;
                        (BigDecimal::from_f64(value)?, Prop::F64(value))
                    }
                    PropType::Decimal { .. } => return Some(CastBound::Exact(Prop::Decimal(v))),
                    _ => return None,
                };
                if round_up {
                    let cast = match v.cmp(&roundtrip) {
                        Ordering::Less => CastBound::Rounded(value),
                        Ordering::Equal => CastBound::Exact(value),
                        Ordering::Greater => CastBound::Rounded(value.next_up()?),
                    };
                    Some(cast)
                } else {
                    let cast = match v.cmp(&roundtrip) {
                        Ordering::Less => CastBound::Rounded(value.next_down()?),
                        Ordering::Equal => CastBound::Exact(value),
                        Ordering::Greater => CastBound::Rounded(value),
                    };
                    Some(cast)
                }
            }
            _ => None,
        }
    }

    /// convert `Prop` into another prop type (primarily for numerical conversions) or return `self` on failure
    pub fn try_cast(self, prop_type: PropType) -> Result<Prop, Prop> {
        // Early return if casting to the same type
        if self.dtype() == prop_type {
            return Ok(self);
        }

        match self {
            Prop::Str(ref v) => match prop_type {
                PropType::U8 => v.parse::<u8>().map(Prop::U8).map_err(|_| self),
                PropType::U16 => v.parse::<u16>().map(Prop::U16).map_err(|_| self),
                PropType::I32 => v.parse::<i32>().map(Prop::I32).map_err(|_| self),
                PropType::I64 => v.parse::<i64>().map(Prop::I64).map_err(|_| self),
                PropType::U32 => v.parse::<u32>().map(Prop::U32).map_err(|_| self),
                PropType::U64 => v.parse::<u64>().map(Prop::U64).map_err(|_| self),
                PropType::F32 => v.parse::<f32>().map(Prop::F32).map_err(|_| self),
                PropType::F64 => v.parse::<f64>().map(Prop::F64).map_err(|_| self),
                PropType::Bool => v.parse::<bool>().map(Prop::Bool).map_err(|_| self),
                PropType::NDTime => v
                    .parse::<NaiveDateTime>()
                    .map(Prop::NDTime)
                    .map_err(|_| self),
                PropType::DTime => v
                    .parse::<DateTime<Utc>>()
                    .map(Prop::DTime)
                    .map_err(|_| self),
                PropType::Decimal { scale } => v
                    .parse::<BigDecimal>()
                    .map(|v| Prop::Decimal(v.with_scale(scale)))
                    .map_err(|_| self),
                _ => Err(self),
            },
            Prop::Bool(v) => match prop_type {
                PropType::Str => Ok(Prop::Str(v.to_string().into())),
                PropType::U8 => Ok(Prop::U8(v as _)),
                PropType::U16 => Ok(Prop::U16(v as _)),
                PropType::I32 => Ok(Prop::I32(v as _)),
                PropType::I64 => Ok(Prop::I64(v as _)),
                PropType::U32 => Ok(Prop::U32(v as _)),
                PropType::U64 => Ok(Prop::U64(v as _)),
                PropType::F32 => Ok(Prop::F32(if v { 1.0 } else { 0.0 })),
                PropType::F64 => Ok(Prop::F64(if v { 1.0 } else { 0.0 })),
                PropType::Bool => unreachable!("Same type case handled above"),
                PropType::Decimal { scale } => {
                    let val = if v {
                        BigDecimal::from(1)
                    } else {
                        BigDecimal::from(0)
                    };
                    Ok(Prop::Decimal(val.with_scale(scale)))
                }
                _ => Err(self),
            },
            v @ Prop::List(_) => Err(v),
            v @ Prop::Map(_) => Err(v),
            Prop::NDTime(v) => match prop_type {
                PropType::Str => Ok(Prop::Str(v.to_string().into())),
                PropType::I64 => Ok(Prop::I64(v.and_utc().timestamp())),
                PropType::U64 => {
                    let ts = v.and_utc().timestamp();
                    if ts >= 0 {
                        Ok(Prop::U64(ts as u64))
                    } else {
                        Err(self)
                    }
                }
                PropType::DTime => Ok(Prop::DTime(v.and_utc())),
                PropType::NDTime => unreachable!("Same type case handled above"),
                _ => Err(self),
            },
            Prop::DTime(v) => match prop_type {
                PropType::Str => Ok(Prop::Str(v.to_rfc3339().into())),
                PropType::I64 => Ok(Prop::I64(v.timestamp())),
                PropType::U64 => {
                    let ts = v.timestamp();
                    if ts >= 0 {
                        Ok(Prop::U64(ts as u64))
                    } else {
                        Err(self)
                    }
                }
                PropType::NDTime => Ok(Prop::NDTime(v.naive_utc())),
                PropType::DTime => unreachable!("Same type case handled above"),
                _ => Err(self),
            },
            Prop::Decimal(v) => match prop_type {
                PropType::Str => Some(Prop::Str(v.to_string().into())),
                PropType::U8 => v.to_u8().map(Prop::U8),
                PropType::U16 => v.to_u16().map(Prop::U16),
                PropType::I32 => v.to_i32().map(Prop::I32),
                PropType::I64 => v.to_i64().map(Prop::I64),
                PropType::U32 => v.to_u32().map(Prop::U32),

                PropType::U64 => v.to_u64().map(Prop::U64),
                PropType::F32 => v.to_f32().map(Prop::F32),
                PropType::F64 => v.to_f64().map(Prop::F64),
                PropType::Bool => Some(Prop::Bool(v != 0)),
                PropType::Decimal { scale } => Some(Prop::Decimal(v.with_scale(scale))),
                _ => None,
            }
            .ok_or(Prop::Decimal(v)),
            _ => match prop_type {
                // Numeric conversions using num_traits
                PropType::U8 => self.cast_num_inner::<u8>().map(Prop::U8),
                PropType::U16 => self.cast_num_inner::<u16>().map(Prop::U16),
                PropType::I32 => self.cast_num_inner::<i32>().map(Prop::I32),
                PropType::I64 => self.cast_num_inner::<i64>().map(Prop::I64),
                PropType::U32 => self.cast_num_inner::<u32>().map(Prop::U32),
                PropType::U64 => self.cast_num_inner::<u64>().map(Prop::U64),
                PropType::F32 => self.cast_num_inner::<f32>().map(Prop::F32),
                PropType::F64 => self.cast_num_inner::<f64>().map(Prop::F64),
                PropType::Decimal { scale } => self
                    .into_big_decimal()
                    .map(|v| Prop::Decimal(v.with_scale(scale))),
                _ => Err(self),
            },
        }
    }

    #[allow(clippy::wrong_self_convention)]
    fn as_signed_int(self) -> Option<Prop> {
        match self {
            Prop::U8(v) => Some(Prop::I32(v as i32)),
            Prop::U16(v) => Some(Prop::I32(v as i32)),
            Prop::U32(v) => {
                if v > i32::MAX as u32 {
                    Some(Prop::I64(v as i64))
                } else {
                    Some(Prop::I32(v as i32))
                }
            }
            Prop::U64(v) => {
                if v > i64::MAX as u64 {
                    Some(Prop::Decimal(BigDecimal::from(v)))
                } else {
                    Some(Prop::I64(v as i64))
                }
            }
            v @ (Prop::I32(_) | Prop::I64(_)) => Some(v),
            _ => None,
        }
    }

    /// Cast a pair of values to a common compatible dtype for numeric operations
    ///
    /// float and decimal have priority over integers, left has priority over right
    pub fn try_cast_compatible_numeric(self, other: Prop) -> Option<(Prop, Prop)> {
        if !self.is_numeric() || !other.is_numeric() {
            return None;
        }

        match self.dtype() {
            dt @ (PropType::Decimal { .. } | PropType::F32 | PropType::F64) => {
                Some((self, other.cast(dt)?))
            }
            this_dt => match other.dtype() {
                other_dt @ (PropType::Decimal { .. } | PropType::F32 | PropType::F64) => {
                    Some((self.cast(other_dt)?, other))
                }
                other_dt => match other.try_cast(this_dt) {
                    Ok(other) => Some((self, other)),
                    Err(other) => match self.try_cast(other_dt) {
                        Ok(this) => Some((this, other)),
                        Err(this) => this
                            .as_signed_int()?
                            .try_cast_compatible_numeric(other.as_signed_int()?),
                    },
                },
            },
        }
    }

    /// Losslessly widen unsigned integer variants to u64.
    #[inline]
    pub fn as_u64_lossless(&self) -> Option<u64> {
        match self {
            Prop::U8(v) => Some(*v as u64),
            Prop::U16(v) => Some(*v as u64),
            Prop::U32(v) => Some(*v as u64),
            Prop::U64(v) => Some(*v),
            _ => None,
        }
    }

    /// Losslessly widen signed integer variants to i64.
    #[inline]
    pub fn as_i64_lossless(&self) -> Option<i64> {
        match self {
            Prop::I32(v) => Some(*v as i64),
            Prop::I64(v) => Some(*v),
            _ => None,
        }
    }

    /// Losslessly widen float variants to f64.
    #[inline]
    pub fn as_f64_lossless(&self) -> Option<f64> {
        match self {
            Prop::F32(v) => Some(*v as f64),
            Prop::F64(v) => Some(*v),
            _ => None,
        }
    }

    pub fn try_from_bd(bd: BigDecimal) -> Result<Prop, InvalidBigDecimal> {
        decimal_parts(&bd)?;
        Ok(Prop::Decimal(bd))
    }

    pub fn map(vals: impl IntoIterator<Item = (impl Into<ArcStr>, impl Into<Prop>)>) -> Self {
        let h_map: PropMap = vals
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        Prop::Map(h_map.into())
    }

    pub fn as_map(&self) -> Option<SerdeArrowMap<'_>> {
        match self {
            Prop::Map(map) => Some(SerdeArrowMap(map)),
            _ => None,
        }
    }

    pub fn dtype(&self) -> PropType {
        match self {
            Prop::Str(_) => PropType::Str,
            Prop::U8(_) => PropType::U8,
            Prop::U16(_) => PropType::U16,
            Prop::I32(_) => PropType::I32,
            Prop::I64(_) => PropType::I64,
            Prop::U32(_) => PropType::U32,
            Prop::U64(_) => PropType::U64,
            Prop::F32(_) => PropType::F32,
            Prop::F64(_) => PropType::F64,
            Prop::Bool(_) => PropType::Bool,
            Prop::List(list) => PropType::List(Box::new(list.dtype())),
            Prop::Map(map) => PropType::map(map.iter().map(|(k, v)| (k, v.dtype()))),
            Prop::NDTime(_) => PropType::NDTime,
            Prop::DTime(_) => PropType::DTime,
            Prop::Decimal(d) => PropType::Decimal {
                scale: d.as_bigint_and_scale().1,
            },
        }
    }

    pub fn str<S: Into<ArcStr>>(s: S) -> Prop {
        Prop::Str(s.into())
    }

    pub fn list<P: Into<Prop>, I: IntoIterator<Item = P>>(vals: I) -> Result<Prop, PropTypeError> {
        Ok(Prop::List(PropArray::try_from(
            vals.into_iter().map_into().collect::<Vec<_>>(),
        )?))
    }

    pub fn list_unchecked<P: Into<Prop>, I: IntoIterator<Item = P>>(vals: I) -> Prop {
        Self::list(vals).unwrap_or_else(|e| panic!("Failed to construct list {e}"))
    }

    /// Consume a numeric prop into a `BigDecimal` — exact for integers and existing decimals, the
    /// nearest decimal for floats. `None` for non-numerics (and non-finite floats).
    fn into_big_decimal(self) -> Result<BigDecimal, Prop> {
        match self {
            Prop::Decimal(d) => Ok(d),
            Prop::F32(v) => BigDecimal::from_f64(v as f64).ok_or(Prop::F32(v)),
            Prop::F64(v) => BigDecimal::from_f64(v).ok_or(Prop::F64(v)),
            other => other.as_i128().map(BigDecimal::from).ok_or(other),
        }
    }

    pub fn is_unsigned_int(&self) -> bool {
        matches!(
            self,
            Prop::U8(_) | Prop::U16(_) | Prop::U32(_) | Prop::U64(_)
        )
    }

    pub fn is_signed_int(&self) -> bool {
        matches!(self, Prop::I32(_) | Prop::I64(_))
    }

    pub fn is_int(&self) -> bool {
        self.is_unsigned_int() || self.is_signed_int()
    }

    pub fn min(self, other: Prop) -> Option<Prop> {
        self.compare(&other).map(|ord| match ord {
            Ordering::Less | Ordering::Equal => self,
            Ordering::Greater => other,
        })
    }

    pub fn max(self, other: Prop) -> Option<Prop> {
        self.compare(&other).map(|ord| match ord {
            Ordering::Less => other,
            Ordering::Equal | Ordering::Greater => self,
        })
    }

    /// The numeric value as `i128` (all integer variants fit), or `None` for non-integers.
    fn as_i128(&self) -> Option<i128> {
        Some(match self {
            Prop::U8(v) => *v as i128,
            Prop::U16(v) => *v as i128,
            Prop::U32(v) => *v as i128,
            Prop::U64(v) => *v as i128,
            Prop::I32(v) => *v as i128,
            Prop::I64(v) => *v as i128,
            _ => return None,
        })
    }

    /// True for every numeric variant (integers, floats and `Decimal`); false otherwise.
    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            Prop::U8(_)
                | Prop::U16(_)
                | Prop::U32(_)
                | Prop::U64(_)
                | Prop::I32(_)
                | Prop::I64(_)
                | Prop::F32(_)
                | Prop::F64(_)
                | Prop::Decimal(_)
        )
    }

    /// [`PartialOrd`] with floats, also inside lists, in their total order (`f64::total_cmp`),
    /// for sorting: NaN equal to everything is not an order, and `sort_by` panics on one.
    pub fn total_cmp(&self, other: &Prop) -> Option<Ordering> {
        match (self, other) {
            (Prop::F32(a), Prop::F32(b)) => Some(a.total_cmp(b)),
            (Prop::F64(a), Prop::F64(b)) => Some(a.total_cmp(b)),
            (Prop::List(a), Prop::List(b)) => {
                for (a, b) in a.iter_all().zip(b.iter_all()) {
                    let ord = match (a, b) {
                        (Some(a), Some(b)) => a.total_cmp(&b)?,
                        (a, b) => a.is_some().cmp(&b.is_some()),
                    };
                    if ord.is_ne() {
                        return Some(ord);
                    }
                }
                Some(a.len().cmp(&b.len()))
            }
            _ => self.partial_cmp(other),
        }
    }

    /// Order two props, widening across every numeric variant: two integers compare exactly (via
    /// `i128`), a `Decimal` on either side compares exactly in `Decimal`, and any remaining mix
    /// compares via `f64`. Non-numeric variants fall back to the same-type ordering ([`PartialOrd`]);
    /// incomparable pairs return `None`.
    pub fn compare(&self, other: &Prop) -> Option<Ordering> {
        self.partial_cmp(other).or_else(|| {
            // A `Decimal` on either side: compare exactly in `Decimal` rather than losing precision
            // through `f64`.
            if matches!(self, Prop::Decimal(_)) || matches!(other, Prop::Decimal(_)) {
                if let (Some(a), Some(b)) = (
                    self.clone().into_big_decimal().ok(),
                    other.clone().into_big_decimal().ok(),
                ) {
                    return a.partial_cmp(&b);
                }
            }
            if let (Some(a), Some(b)) = (self.as_i128(), other.as_i128()) {
                return a.partial_cmp(&b);
            }

            if let (Some((a, a_error)), Some((b, b_error))) =
                (self.as_f64_and_error(), other.as_f64_and_error())
            {
                // at most one error can actually be non-trivial, otherwise it would have been handled by another case
                let cmp = a.partial_cmp(&b)?;
                return Some(cmp.then(b_error).then(a_error.reverse()));
            }
            None
        })
    }

    /// convert to float and return roundtrip error direction
    fn as_f64_and_error(&self) -> Option<(f64, Ordering)> {
        fn small_int<T: PrimInt>(v: &T) -> Option<(f64, Ordering)> {
            Some((v.to_f64()?, Ordering::Equal))
        }
        fn with_error<T: FromPrimitive + ToPrimitive + Ord>(v: &T) -> Option<(f64, Ordering)> {
            let f = v.to_f64()?;
            match T::from_f64(f) {
                Some(r) => Some((f, r.cmp(v))),
                None => {
                    // out of range for type we started with due to rounding
                    if f < 0.0 {
                        // negative, round trip would be smaller than minimum value for type
                        Some((f, Ordering::Less))
                    } else {
                        Some((f, Ordering::Greater))
                    }
                }
            }
        }
        match self {
            Prop::U8(v) => small_int(v),
            Prop::U16(v) => small_int(v),
            Prop::I32(v) => small_int(v),
            Prop::I64(v) => with_error(v),
            Prop::U32(v) => small_int(v),
            Prop::U64(v) => with_error(v),
            Prop::F64(v) => Some((*v, Ordering::Equal)),
            Prop::F32(v) => Some((*v as f64, Ordering::Equal)),
            Prop::Decimal(v) => with_error(v),
            _ => None,
        }
    }

    /// True if two props are equal. Every numeric variant is widened (`1i64 == 1.0f64 ==
    /// Decimal(1)`); every other type uses structural equality ([`PartialEq`]), so strings, bools,
    /// lists and maps compare as usual.
    pub fn equals(&self, other: &Prop) -> bool {
        if self.is_numeric() && other.is_numeric() {
            self.compare(other) == Some(Ordering::Equal)
        } else {
            self == other
        }
    }

    /// The mean of numeric `props` as an `F64` prop, or `None` if empty or any value is non-numeric.
    /// Folds [`add`](Prop::add), so the running sum stays exact (widening and spilling to `Decimal`
    /// rather than drifting in `f64`), and converts once for the final division.
    pub fn mean(props: impl IntoIterator<Item = Prop>) -> Option<Prop> {
        let mut it = props.into_iter();
        let mut sum = it.next()?;
        let mut count = 1u64;
        for p in it {
            sum = sum.add(p)?;
            count += 1;
        }
        Some(Prop::F64(sum.as_f64()? / count as f64))
    }

    /// The median of numeric `props` as an `F64` prop (mean of the two middle values on even
    /// length), or `None` if empty or any value is non-numeric. Sorts exactly via
    /// [`compare`](Prop::compare) — so values beyond `2^53` order correctly, unlike an `f64` sort —
    /// then converts only the one or two middle values.
    pub fn median(mut vals: Vec<Prop>) -> Option<Prop> {
        if vals.is_empty() || !vals.iter().all(|p| p.is_numeric()) {
            return None;
        }
        vals.sort_by(|a, b| a.compare(b).unwrap_or(Ordering::Equal));
        let n = vals.len();
        let m = if n % 2 == 1 {
            vals[n / 2].as_f64()?
        } else {
            (vals[n / 2 - 1].as_f64()? + vals[n / 2].as_f64()?) / 2.0
        };
        Some(Prop::F64(m))
    }
}

impl Add for Prop {
    type Output = Option<Prop>;

    /// Add two props. Same-type integer sums keep their type, bumping one size up on overflow
    /// (`u8`→`u16`→…→`u64`→`Decimal`, `i32`→`i64`→`Decimal`). A *cross-type* numeric pair widens to
    /// the widest type in the common family — two unsigned → `U64`, any signed → `I64`, any float →
    /// `F64`, any `Decimal` → `Decimal` — spilling to `Decimal` past `u64`/`i64`, so the result is
    /// never narrower than either operand. Strings and lists concatenate; other types return `None`.
    fn add(self, other: Prop) -> Self::Output {
        use Prop::*;
        match (self, other) {
            // Same integer type: checked add is the fast path; on overflow the sum always fits
            // exactly one size up (two `u16`s fit a `u32`, …), so bump deterministically — no range
            // checks. `u64`/`i64` have no wider integer, so they spill to exact `Decimal`.
            (U8(a), U8(b)) => Some(match a.checked_add(b) {
                Some(v) => U8(v),
                None => U16(a as u16 + b as u16),
            }),
            (U16(a), U16(b)) => Some(match a.checked_add(b) {
                Some(v) => U16(v),
                None => U32(a as u32 + b as u32),
            }),
            (U32(a), U32(b)) => Some(match a.checked_add(b) {
                Some(v) => U32(v),
                None => U64(a as u64 + b as u64),
            }),
            (U64(a), U64(b)) => Some(match a.checked_add(b) {
                Some(v) => U64(v),
                None => Decimal(BigDecimal::from(a as u128 + b as u128)),
            }),
            (I32(a), I32(b)) => Some(match a.checked_add(b) {
                Some(v) => I32(v),
                None => I64(a as i64 + b as i64),
            }),
            (I64(a), I64(b)) => Some(match a.checked_add(b) {
                Some(v) => I64(v),
                None => Decimal(BigDecimal::from(a as i128 + b as i128)),
            }),
            (F32(a), F32(b)) => Some(F32(a + b)),
            (F64(a), F64(b)) => Some(F64(a + b)),
            (Str(a), Str(b)) => Some(Str((a.to_string() + b.as_ref()).into())),
            (Decimal(a), Decimal(b)) => Some(Decimal(a + b)),
            (List(a), List(b)) => Some(List(a.join(&b).ok()?)),
            // Cross-type numeric pair: cast to a common compatible dtype, non-numeric fails
            (a, b) => {
                let (left, right) = a.try_cast_compatible_numeric(b)?;
                left.add(right)
            }
        }
    }
}

impl Sub for Prop {
    type Output = Option<Prop>;

    /// Subtract two numeric props, widening to the common family like the [`Add`] impl. An
    /// unsigned difference that goes negative drops to the signed family. `None` for non-numerics.
    fn sub(self, other: Prop) -> Self::Output {
        use Prop::*;
        match (self, other) {
            (U8(a), U8(b)) => match a.checked_sub(b) {
                Some(v) => Some(U8(v)),
                None => U8(a).as_signed_int()?.sub(U8(b).as_signed_int()?),
            },
            (U16(a), U16(b)) => match a.checked_sub(b) {
                Some(v) => Some(U16(v)),
                None => U16(a).as_signed_int()?.sub(U16(b).as_signed_int()?),
            },
            (U32(a), U32(b)) => match a.checked_sub(b) {
                Some(v) => Some(U32(v)),
                None => U32(a).as_signed_int()?.sub(U32(b).as_signed_int()?),
            },
            (U64(a), U64(b)) => match a.checked_sub(b) {
                Some(v) => Some(U64(v)),
                None => U64(a).as_signed_int()?.sub(U64(b).as_signed_int()?),
            },
            (I32(a), I32(b)) => Some(match a.checked_sub(b) {
                Some(v) => I32(v),
                None => I64(a as i64 - b as i64),
            }),
            (I64(a), I64(b)) => Some(match a.checked_sub(b) {
                Some(v) => I64(v),
                None => Decimal(BigDecimal::from(a as i128 - b as i128)),
            }),
            (F32(a), F32(b)) => Some(F32(a - b)),
            (F64(a), F64(b)) => Some(F64(a - b)),
            (Decimal(a), Decimal(b)) => Some(Decimal(a - b)),
            (a, b) => {
                let (a, b) = a.try_cast_compatible_numeric(b)?;
                a.sub(b)
            }
        }
    }
}

impl Mul for Prop {
    type Output = Option<Prop>;

    /// Multiply two numeric props, widening to the common family like the [`Add`] impl (spilling
    /// to an exact `Decimal` past `u64`/`i64`). `None` for non-numerics.
    fn mul(self, other: Prop) -> Self::Output {
        use Prop::*;
        match (self, other) {
            (U8(a), U8(b)) => match a.checked_mul(b) {
                Some(v) => Some(U8(v)),
                None => U16(a as u16).mul(U16(b as u16)),
            },
            (U16(a), U16(b)) => match a.checked_mul(b) {
                Some(v) => Some(U16(v)),
                None => U32(a as u32).mul(U32(b as u32)),
            },
            (U32(a), U32(b)) => match a.checked_mul(b) {
                Some(v) => Some(U32(v)),
                None => U64(a as u64).mul(U64(b as u64)),
            },
            (U64(a), U64(b)) => match a.checked_mul(b) {
                Some(v) => Some(U64(v)),
                None => {
                    Decimal(BigDecimal::from(a as i128)).mul(Decimal(BigDecimal::from(b as i128)))
                }
            },
            (I32(a), I32(b)) => match a.checked_mul(b) {
                Some(v) => Some(I32(v)),
                None => I64(a as i64).mul(I64(b as i64)),
            },
            (I64(a), I64(b)) => match a.checked_mul(b) {
                Some(v) => Some(I64(v)),
                None => {
                    Decimal(BigDecimal::from(a as i128)).mul(Decimal(BigDecimal::from(b as i128)))
                }
            },
            (F32(a), F32(b)) => Some(F32(a * b)),
            (F64(a), F64(b)) => Some(F64(a * b)),
            (Decimal(a), Decimal(b)) => Some(Decimal(a * b)),
            (a, b) => {
                let (a, b) = a.try_cast_compatible_numeric(b)?;
                a.mul(b)
            }
        }
    }
}

impl Div for Prop {
    type Output = Option<Prop>;

    /// Divide two numeric props by true division: integers divide as `f64` (`5 / 2 == 2.5`),
    /// decimals divide exactly in `Decimal`. Division by zero is `None` for `Decimal` and otherwise
    /// follows floating point division semantics.
    fn div(self, other: Prop) -> Self::Output {
        use Prop::*;
        match self {
            F64(v) => Some(F64(v / other.as_f64()?)),
            F32(v) => Some(F32(v / other.as_f32()?)),
            Decimal(v) => {
                let other = other.into_big_decimal().ok()?;
                if !other.is_zero() {
                    Some(Decimal(v / other))
                } else {
                    None
                }
            }
            _ => Some(F64(self.as_f64()? / other.as_f64()?)),
        }
    }
}

pub fn list_array_from_props<P: Serialize + fmt::Debug + Clone>(
    dt: &DataType,
    props: impl IntoIterator<Item = Option<P>>,
) -> Result<LargeListArray, serde_arrow::Error> {
    let fields: Fields = vec![Field::new("value", dt.clone(), true)].into();
    let mut builder = ArrayBuilder::from_arrow(&fields)?;

    for value in props {
        builder.push(SerdeRow { value })?;
    }

    let arrays = builder.to_arrow()?;

    Ok(arrays.first().unwrap().as_list::<i64>().clone())
}

pub fn struct_array_from_props<P: Serialize>(
    dt: &DataType,
    props: impl IntoIterator<Item = Option<P>>,
) -> Result<StructArray, serde_arrow::Error> {
    let fields = [FieldRef::new(Field::new("value", dt.clone(), true))];
    let mut builder = ArrayBuilder::from_arrow(&fields)?;

    for p in props {
        builder.push(SerdeRow { value: p })?
    }

    let arrays = builder.to_arrow()?;

    Ok(arrays.first().unwrap().as_struct().clone())
}

impl Display for Prop {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        match self {
            Prop::Str(value) => write!(f, "{}", value),
            Prop::U8(value) => write!(f, "{}", value),
            Prop::U16(value) => write!(f, "{}", value),
            Prop::I32(value) => write!(f, "{}", value),
            Prop::I64(value) => write!(f, "{}", value),
            Prop::U32(value) => write!(f, "{}", value),
            Prop::U64(value) => write!(f, "{}", value),
            Prop::F32(value) => write!(f, "{}", value),
            Prop::F64(value) => write!(f, "{}", value),
            Prop::Bool(value) => write!(f, "{}", value),
            Prop::DTime(value) => write!(f, "{}", value),
            Prop::NDTime(value) => write!(f, "{}", value),
            Prop::List(value) => {
                write!(
                    f,
                    "[{}]",
                    value
                        .iter()
                        .map(|item| {
                            match item {
                                Prop::Str(_) => {
                                    format!("\"{}\"", item)
                                }
                                _ => {
                                    format!("{}", item)
                                }
                            }
                        })
                        .join(", ")
                )
            }
            Prop::Map(value) => {
                write!(
                    f,
                    "{{{}}}",
                    value
                        .iter()
                        .map(|(key, val)| {
                            match val {
                                Prop::Str(_) => {
                                    format!("\"{}\": \"{}\"", key, val)
                                }
                                _ => {
                                    format!("\"{}\": {}", key, val)
                                }
                            }
                        })
                        .join(", ")
                )
            }
            Prop::Decimal(d) => write!(f, "{d}"),
        }
    }
}

impl From<&str> for Prop {
    fn from(s: &str) -> Self {
        Prop::Str(s.into())
    }
}

impl From<String> for Prop {
    fn from(s: String) -> Self {
        Prop::Str(s.into())
    }
}

impl From<HashMap<ArcStr, Prop>> for Prop {
    fn from(value: HashMap<ArcStr, Prop>) -> Self {
        Prop::Map(Arc::new(value.into_iter().collect()))
    }
}

impl From<FxHashMap<ArcStr, Prop>> for Prop {
    fn from(value: FxHashMap<ArcStr, Prop>) -> Self {
        Prop::Map(Arc::new(value.into_iter().collect()))
    }
}

impl From<PropMap> for Prop {
    fn from(value: PropMap) -> Self {
        Prop::Map(Arc::new(value))
    }
}

impl TryFrom<Vec<Prop>> for Prop {
    type Error = PropTypeError;

    fn try_from(value: Vec<Prop>) -> Result<Self, Self::Error> {
        Ok(Prop::List(value.try_into()?))
    }
}

impl From<&Prop> for Prop {
    fn from(value: &Prop) -> Self {
        value.clone()
    }
}

impl From<ArrayRef> for Prop {
    fn from(value: ArrayRef) -> Self {
        Prop::List(PropArray::from(value))
    }
}

pub trait IntoPropMap {
    fn into_prop_map(self) -> Prop;
}

impl<I: IntoIterator<Item = (K, V)>, K: Into<ArcStr>, V: Into<Prop>> IntoPropMap for I {
    fn into_prop_map(self) -> Prop {
        Prop::Map(Arc::new(
            self.into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        ))
    }
}

pub trait IntoPropList {
    fn into_prop_list(self) -> Result<Prop, PropTypeError>;
}

impl<I: IntoIterator<Item = K>, K: Into<Prop>> IntoPropList for I {
    fn into_prop_list(self) -> Result<Prop, PropTypeError> {
        let vec = self.into_iter().map(|v| v.into()).collect::<Vec<_>>();
        Prop::try_from(vec)
    }
}

pub trait IntoProp {
    fn into_prop(self) -> Prop;
}

impl<T: Into<Prop>> IntoProp for T {
    fn into_prop(self) -> Prop {
        self.into()
    }
}

pub fn sort_comparable_props(props: Vec<&Prop>) -> Vec<&Prop> {
    // Filter out non-comparable props
    let mut comparable_props: Vec<_> = props
        .into_iter()
        .filter(|p| {
            matches!(
                p,
                Prop::Str(_)
                    | Prop::U8(_)
                    | Prop::U16(_)
                    | Prop::I32(_)
                    | Prop::I64(_)
                    | Prop::U32(_)
                    | Prop::U64(_)
                    | Prop::F32(_)
                    | Prop::F64(_)
                    | Prop::Bool(_)
                    | Prop::NDTime(_)
                    | Prop::DTime(_)
            )
        })
        .collect();

    // Sort the comparable props
    comparable_props.sort_by(|a, b| a.total_cmp(b).unwrap_or(Ordering::Equal));

    comparable_props
}

#[cfg(test)]
mod agg_arith_tests {
    use super::*;

    #[test]
    fn total_cmp_orders_nan_inside_lists() {
        let nan = Prop::list([1.0, f64::NAN]).unwrap();
        let two = Prop::list([1.0, 2.0]).unwrap();
        assert_eq!(nan.partial_cmp(&two), None);
        assert_eq!(nan.total_cmp(&two), Some(Ordering::Greater));
        assert_eq!(nan.total_cmp(&nan), Some(Ordering::Equal));
        let short = Prop::list([1.0]).unwrap();
        assert_eq!(short.total_cmp(&two), Some(Ordering::Less));
    }

    #[test]
    fn add_keeps_type_without_overflow() {
        assert_eq!(Prop::U8(1).add(Prop::U8(2)), Some(Prop::U8(3)));
        assert_eq!(Prop::I64(10).add(Prop::I64(5)), Some(Prop::I64(15)));
        assert_eq!(Prop::F64(1.5).add(Prop::F64(2.25)), Some(Prop::F64(3.75)));
    }

    #[test]
    fn add_widens_integer_on_overflow_then_spills_to_decimal() {
        assert_eq!(Prop::U8(200).add(Prop::U8(200)), Some(Prop::U16(400)));
        assert_eq!(
            Prop::U16(u16::MAX).add(Prop::U16(1)),
            Some(Prop::U32(65536))
        );
        assert_eq!(
            Prop::U32(u32::MAX).add(Prop::U32(1)),
            Some(Prop::U64(4294967296))
        );
        // Past `u64`/`i64` there is no wider integer, so the exact sum spills to `Decimal`, never
        // to a lossy `f64`.
        assert_eq!(
            Prop::U64(u64::MAX).add(Prop::U64(1)),
            Some(Prop::Decimal(BigDecimal::from(u64::MAX as u128 + 1)))
        );
        assert_eq!(
            Prop::I32(i32::MAX).add(Prop::I32(1)),
            Some(Prop::I64(2147483648))
        );
        assert_eq!(
            Prop::I64(i64::MAX).add(Prop::I64(1)),
            Some(Prop::Decimal(BigDecimal::from(i64::MAX as i128 + 1)))
        );
    }

    #[test]
    fn add_mixed_integer_widths() {
        // Cross-type widens to the type on the left if possible, the type of the left argument does
        // not matter
        assert_eq!(Prop::U16(400).add(Prop::U8(200)), Some(Prop::U16(600)));
        assert_eq!(Prop::U16(400).add(Prop::I64(200)), Some(Prop::U16(600)));

        // Overflow is handled by widening the same way as if both types were the same
        assert_eq!(Prop::U8(250).add(Prop::I64(200)), Some(Prop::U16(450)));

        // If casting to the left type is not possible, the right type is tried
        assert_eq!(Prop::U8(200).add(Prop::U64(400)), Some(Prop::U64(600)));

        // Mixed sign casts each side to the corresponding signed type and then applies the same rules
        assert_eq!(Prop::U8(200).add(Prop::I64(-1)), Some(Prop::I64(199)))
    }

    #[test]
    fn add_keeps_decimal_accumulator_exact_in_fold() {
        // A sum that spills to `Decimal` on the first overflow must keep adding exactly in
        // `Decimal` as the fold continues — never drop back to a lossy `f64`.
        let sum = [
            Prop::U64(u64::MAX),
            Prop::U64(u64::MAX),
            Prop::U64(u64::MAX),
        ]
        .into_iter()
        .reduce(|a, b| (a + b).expect("integer sum is always addable"));
        assert_eq!(
            sum,
            Some(Prop::Decimal(BigDecimal::from(3u128 * u64::MAX as u128)))
        );
        // Signed side, and Decimal on the left-hand side too.
        assert_eq!(
            Prop::Decimal(BigDecimal::from(i64::MAX as i128 * 2)).add(Prop::I64(i64::MAX)),
            Some(Prop::Decimal(BigDecimal::from(i64::MAX as i128 * 3)))
        );
    }

    #[test]
    fn add_mixes_integer_and_float_as_f64() {
        // right type wins if left type does not work
        assert_eq!(Prop::I64(1).add(Prop::F64(2.5)), Some(Prop::F64(3.5)));
        assert_eq!(Prop::I32(1).add(Prop::F32(2.5)), Some(Prop::F32(3.5)));

        // left type wins (F32 on the left has priority)
        assert_eq!(Prop::F64(2.5).add(Prop::U8(1)), Some(Prop::F64(3.5)));
        assert_eq!(Prop::F32(1.5).add(Prop::F64(2.0)), Some(Prop::F32(3.5)));
        assert_eq!(Prop::F64(2.0).add(Prop::F32(1.5)), Some(Prop::F64(3.5)));

        assert_eq!(Prop::F64(1.0).add(Prop::str("x")), None);
    }

    #[test]
    fn sub_widens_and_flips_sign_when_negative() {
        assert_eq!(Prop::U8(5).sub(Prop::U8(3)), Some(Prop::U8(2)));
        assert_eq!(Prop::U8(3).sub(Prop::U8(5)), Some(Prop::I32(-2)));
        assert_eq!(Prop::I64(10).sub(Prop::I64(4)), Some(Prop::I64(6)));
        assert_eq!(Prop::F64(2.5).sub(Prop::U8(1)), Some(Prop::F64(1.5)));
        assert_eq!(Prop::Bool(true).sub(Prop::U8(1)), None);
    }

    #[test]
    fn mul_widens_and_spills_to_decimal() {
        assert_eq!(Prop::U8(20).mul(Prop::U8(20)).unwrap(), Prop::U16(400));
        assert_eq!(
            Prop::I32(1000).mul(Prop::I32(1000)),
            Some(Prop::I32(1_000_000))
        );
        assert_eq!(
            Prop::I32(i32::MAX).mul(Prop::I32(2)),
            Some(Prop::I64(i32::MAX as i64 * 2))
        );
        // Product past u64 has no wider integer, so it spills to exact Decimal.
        assert_eq!(
            Prop::U64(u64::MAX).mul(Prop::U64(2)),
            Some(Prop::Decimal(BigDecimal::from(u64::MAX as u128 * 2)))
        );
        assert_eq!(Prop::F32(2.0).mul(Prop::I64(3)), Some(Prop::F32(6.0)));
        assert_eq!(Prop::F64(2.0).mul(Prop::U8(3)), Some(Prop::F64(6.0)));
    }

    #[test]
    fn div_is_true_division() {
        // Integers divide as f64 (no truncation), so 5 / 2 == 2.5.
        assert_eq!(Prop::I64(5).div(Prop::I64(2)), Some(Prop::F64(2.5)));
        assert_eq!(Prop::U8(9).div(Prop::U8(4)), Some(Prop::F64(2.25)));
        assert_eq!(
            Prop::I64(5).div(Prop::I64(0)),
            Some(Prop::F64(f64::INFINITY))
        );
        // Decimals divide exactly, staying Decimal.
        assert_eq!(
            Prop::Decimal(BigDecimal::from(10)).div(Prop::Decimal(BigDecimal::from(4))),
            Some(Prop::Decimal(BigDecimal::from(10) / BigDecimal::from(4)))
        );
        assert_eq!(
            Prop::Decimal(BigDecimal::from(1)).div(Prop::Decimal(BigDecimal::from(0))),
            None
        );
    }

    #[test]
    fn decimal_converts_to_f64() {
        // Root guard for the algorithm weight bugs: a `Decimal` must read as its value, not `None`
        // (which callers like `balance`/`pagerank`/`dijkstra` treat as missing or `.unwrap()`).
        assert_eq!(Prop::Decimal(BigDecimal::from(3)).as_f64(), Some(3.0));
        assert_eq!(
            Prop::Decimal(BigDecimal::from_f64(2.5).unwrap()).as_f64(),
            Some(2.5)
        );
    }

    #[test]
    fn add_concatenates_strings_and_lists() {
        assert_eq!(
            Prop::str("ab").add(Prop::str("cd")),
            Some(Prop::str("abcd"))
        );
        let a = Prop::list([Prop::I64(1), Prop::I64(2)]).unwrap();
        let b = Prop::list([Prop::I64(3)]).unwrap();
        assert_eq!(
            a.add(b),
            Some(Prop::list([Prop::I64(1), Prop::I64(2), Prop::I64(3)]).unwrap())
        );
    }

    #[test]
    fn add_rejects_lists_with_different_inner_types() {
        let a = Prop::list([1i64, 2, 3]).unwrap();
        let b = Prop::list(["hi", "there"]).unwrap();

        assert_eq!(a.add(b), None);
    }

    #[test]
    fn add_rejects_non_additive_types() {
        assert_eq!(Prop::Bool(true).add(Prop::Bool(false)), None);
    }

    #[test]
    fn compare_widens_across_numeric_types() {
        assert_eq!(Prop::I64(1).compare(&Prop::F64(1.0)), Some(Ordering::Equal));
        assert_eq!(Prop::U8(2).compare(&Prop::I64(5)), Some(Ordering::Less));
        assert_eq!(
            Prop::F32(2.5).compare(&Prop::I32(2)),
            Some(Ordering::Greater)
        );
        assert_eq!(Prop::I64(1).compare(&Prop::str("x")), None);
    }

    #[test]
    fn equals_widens_numerics_but_not_other_types() {
        assert!(Prop::I64(1).equals(&Prop::F64(1.0)));
        assert!(!Prop::I64(1).equals(&Prop::F64(1.5)));
        assert!(!Prop::I64(1).equals(&Prop::str("1")));
        assert!(Prop::Bool(true).equals(&Prop::Bool(true)));
    }

    #[test]
    fn mean_and_median_are_f64() {
        let xs = vec![Prop::I64(3), Prop::I64(5), Prop::I64(8), Prop::I64(2)];
        assert_eq!(Prop::mean(xs.clone()), Some(Prop::F64(4.5)));
        assert_eq!(Prop::median(xs), Some(Prop::F64(4.0)));
        assert_eq!(Prop::mean(std::iter::empty::<Prop>()), None);
        assert_eq!(Prop::mean([Prop::str("x")]), None);
    }

    #[test]
    fn mean_accumulates_integers_exactly_without_overflow() {
        // Four `i64::MAX`s overflow an i64 sum; accumulated in i128 the mean is exact (= i64::MAX).
        let big = Prop::I64(i64::MAX);
        assert_eq!(
            Prop::mean([big.clone(), big.clone(), big.clone(), big.clone()]),
            Some(Prop::F64(i64::MAX as f64))
        );
    }
}
