use crate::core::{
    entities::properties::prop::{
        data_type_as_prop_type, Prop, PropArray, PropMap, PropType, PropUnwrap,
    },
    storage::arc_str::ArcStr,
};
use array_ext::*;
use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDateTime, Utc};
use indexmap::IndexMap;
use num_bigint::BigInt;
use numpy::{
    datetime::{units::Milliseconds as NumpyMs, Datetime as NumpyDateTime},
    PyArray as NumpyArray,
};
use pyo3::{
    exceptions::PyTypeError,
    intern,
    prelude::*,
    pybacked::PyBackedStr,
    sync::PyOnceLock,
    types::{PyDict, PyFloat, PyInt, PyType},
    Bound, FromPyObject, IntoPyObject, IntoPyObjectExt, Py, PyAny, PyErr, PyResult, Python,
};
use pyo3_arrow::{PyArray, PyDataType};
use std::{ops::Deref, str::FromStr, sync::Arc};

mod array_ext {
    use pyo3::{intern, prelude::*, types::PyTuple};
    use pyo3_arrow::PyArray;

    pub trait ArrayExportExt: Sized {
        fn into_pyarrow<'py>(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>>;
    }

    impl ArrayExportExt for PyArray {
        fn into_pyarrow<'py>(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
            let pyarrow_mod = py.import(intern!(py, "pyarrow"))?;
            pyarrow_mod
                .getattr(intern!(py, "array"))?
                .call1(PyTuple::new(py, vec![self.into_pyobject(py)?])?)
        }
    }
}

fn decimal_cls(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static DECIMAL_CLS: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    DECIMAL_CLS.import(py, "decimal", "Decimal")
}

fn np_int32(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static NP_INT32: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    NP_INT32.import(py, "numpy", "int32")
}

fn np_int64(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static NP_INT32: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    NP_INT32.import(py, "numpy", "int64")
}

fn np_uint8(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static NP_INT32: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    NP_INT32.import(py, "numpy", "uint8")
}

fn np_uint16(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static NP_INT32: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    NP_INT32.import(py, "numpy", "uint16")
}

fn np_uint32(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static NP_INT32: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    NP_INT32.import(py, "numpy", "uint32")
}

fn np_uint64(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static NP_INT32: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    NP_INT32.import(py, "numpy", "uint64")
}

fn np_float32(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static NP_INT32: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    NP_INT32.import(py, "numpy", "float32")
}

fn np_float64(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    static NP_INT32: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    NP_INT32.import(py, "numpy", "float64")
}

impl<'py> IntoPyObject<'py> for PropArray {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let array = match self {
            PropArray::Vec(props) => {
                let mut iter = props.iter().peekable();
                match iter.peek() {
                    Some(Prop::U8(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_u8()))
                            .into_any()
                    }
                    Some(Prop::U16(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_u16()))
                            .into_any()
                    }
                    Some(Prop::U32(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_u32()))
                            .into_any()
                    }
                    Some(Prop::U64(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_u64()))
                            .into_any()
                    }
                    Some(Prop::I32(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_i32()))
                            .into_any()
                    }
                    Some(Prop::I64(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_i64()))
                            .into_any()
                    }
                    Some(Prop::F32(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_f32()))
                            .into_any()
                    }
                    Some(Prop::F64(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_f64()))
                            .into_any()
                    }
                    Some(Prop::Bool(_)) => {
                        NumpyArray::from_iter(py, iter.filter_map(|p| p.clone().into_bool()))
                            .into_any()
                    }
                    Some(Prop::DTime(_)) => NumpyArray::from_iter(
                        py,
                        iter.filter_map(|p| {
                            p.clone()
                                .into_dtime()
                                .map(|dt| NumpyDateTime::<NumpyMs>::from(dt.timestamp_millis()))
                        }),
                    )
                    .into_any(),
                    Some(Prop::NDTime(_)) => NumpyArray::from_iter(
                        py,
                        iter.filter_map(|p| {
                            p.clone().into_ndtime().map(|dt| {
                                NumpyDateTime::<NumpyMs>::from(dt.and_utc().timestamp_millis())
                            })
                        }),
                    )
                    .into_any(),
                    _ => NumpyArray::from_iter(py, iter.filter_map(|p| p.into_py_any(py).ok()))
                        .into_any(),
                }
            }
            PropArray::Array(props) => PyArray::from_array_ref(props)
                .into_pyarrow(py)?
                .call_method(intern!(py, "to_numpy"), (false, false), None)?,
        };
        Ok(array)
    }
}

impl<'py> IntoPyObject<'py> for Prop {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Ok(match self {
            Prop::Str(s) => s.into_pyobject(py)?.into_any(),
            Prop::Bool(bool) => bool.into_bound_py_any(py)?,
            Prop::U8(u8) => u8.into_pyobject(py)?.into_any(),
            Prop::U16(u16) => u16.into_pyobject(py)?.into_any(),
            Prop::I64(i64) => i64.into_pyobject(py)?.into_any(),
            Prop::U64(u64) => u64.into_pyobject(py)?.into_any(),
            Prop::F64(f64) => f64.into_pyobject(py)?.into_any(),
            Prop::DTime(dtime) => dtime.into_pyobject(py)?.into_any(),
            Prop::NDTime(ndtime) => ndtime.into_pyobject(py)?.into_any(),
            Prop::I32(v) => v.into_pyobject(py)?.into_any(),
            Prop::U32(v) => v.into_pyobject(py)?.into_any(),
            Prop::F32(v) => v.into_pyobject(py)?.into_any(),
            Prop::List(v) => v.into_pyobject(py)?.into_any(),
            Prop::Map(v) => v.deref().clone().into_pyobject(py)?.into_any(),
            Prop::Decimal(d) => {
                let decl_cls = decimal_cls(py)?;
                decl_cls.call1((d.to_string(),))?
            }
        })
    }
}

impl<'a, 'py: 'a> IntoPyObject<'py> for &'a Prop {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Ok(match self {
            Prop::Str(s) => s.into_pyobject(py)?.into_any(),
            Prop::Bool(bool) => bool.into_bound_py_any(py)?,
            Prop::U8(u8) => u8.into_pyobject(py)?.into_any(),
            Prop::U16(u16) => u16.into_pyobject(py)?.into_any(),
            Prop::I64(i64) => i64.into_pyobject(py)?.into_any(),
            Prop::U64(u64) => u64.into_pyobject(py)?.into_any(),
            Prop::F64(f64) => f64.into_pyobject(py)?.into_any(),
            Prop::DTime(dtime) => dtime.into_pyobject(py)?.into_any(),
            Prop::NDTime(ndtime) => ndtime.into_pyobject(py)?.into_any(),
            Prop::I32(v) => v.into_pyobject(py)?.into_any(),
            Prop::U32(v) => v.into_pyobject(py)?.into_any(),
            Prop::F32(v) => v.into_pyobject(py)?.into_any(),
            Prop::List(PropArray::Array(arr_ref)) => {
                PyArray::from_array_ref(arr_ref.clone()).into_pyarrow(py)?
            }
            Prop::List(PropArray::Vec(v)) => v.into_pyobject(py)?.into_any(),
            Prop::Map(v) => v.deref().clone().into_pyobject(py)?.into_any(),
            Prop::Decimal(d) => {
                let decl_cls = decimal_cls(py)?;
                decl_cls.call1((d.to_string(),))?
            }
        })
    }
}

/// A typed property value, built with the static constructors such as `Prop.u8()` or `Prop.decimal()`
/// to fix the stored type instead of inferring it from the Python value.
#[pyclass(name = "Prop", module = "raphtory", eq)]
#[derive(PartialEq)]
pub struct PyProp(pub Prop);

#[pymethods]
impl PyProp {
    /// Construct a `Prop` holding an unsigned 8-bit integer.
    ///
    /// Arguments:
    ///     value (int): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn u8(value: u8) -> Self {
        PyProp(Prop::U8(value))
    }

    /// Construct a `Prop` holding an unsigned 16-bit integer.
    ///
    /// Arguments:
    ///     value (int): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn u16(value: u16) -> Self {
        PyProp(Prop::U16(value))
    }

    /// Construct a `Prop` holding an unsigned 32-bit integer.
    ///
    /// Arguments:
    ///     value (int): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn u32(value: u32) -> Self {
        PyProp(Prop::U32(value))
    }

    /// Construct a `Prop` holding an unsigned 64-bit integer.
    ///
    /// Arguments:
    ///     value (int): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn u64(value: u64) -> Self {
        PyProp(Prop::U64(value))
    }

    /// Construct a `Prop` holding a signed 32-bit integer.
    ///
    /// Arguments:
    ///     value (int): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn i32(value: i32) -> Self {
        PyProp(Prop::I32(value))
    }

    /// Construct a `Prop` holding a signed 64-bit integer.
    ///
    /// Arguments:
    ///     value (int): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn i64(value: i64) -> Self {
        PyProp(Prop::I64(value))
    }

    /// Construct a `Prop` holding a 32-bit float.
    ///
    /// Arguments:
    ///     value (float): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn f32(value: f32) -> Self {
        PyProp(Prop::F32(value))
    }

    /// Construct a `Prop` holding a 64-bit float.
    ///
    /// Arguments:
    ///     value (float): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn f64(value: f64) -> Self {
        PyProp(Prop::F64(value))
    }

    /// Construct a `Prop` holding a string.
    ///
    /// Arguments:
    ///     value (str): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn str(value: &str) -> Self {
        PyProp(Prop::str(value))
    }

    /// Construct a `Prop` holding a boolean.
    ///
    /// Arguments:
    ///     value (bool): the value to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn bool(value: bool) -> Self {
        PyProp(Prop::Bool(value))
    }

    /// Construct a `Prop` holding a list of values.
    ///
    /// Arguments:
    ///     values (list): the values to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn list(values: &Bound<'_, PyAny>) -> PyResult<Self> {
        let elems: Vec<Prop> = values.extract()?;
        Ok(PyProp(Prop::list(elems)?))
    }

    /// Construct a `Prop` holding a string-keyed map of values.
    ///
    /// Arguments:
    ///     dict (dict[str, Any]): the map to wrap.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn map(dict: Bound<'_, PyDict>) -> PyResult<Self> {
        let mut map = PropMap::default();
        for (k, v) in dict.iter() {
            map.insert(ArcStr::from(k.extract::<String>()?), v.extract::<Prop>()?);
        }

        Ok(PyProp(Prop::Map(Arc::new(map))))
    }

    /// Construct a `Prop` holding a timezone-aware UTC datetime.
    ///
    /// Accepts a datetime whose tzinfo is `datetime.timezone.utc`, or a naive datetime,
    /// which is treated as UTC. Any other tzinfo raises `TypeError`.
    ///
    /// Arguments:
    ///     value (datetime): a UTC or naive datetime.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn aware_datetime(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(dt) = value.extract::<DateTime<Utc>>() {
            return Ok(PyProp(Prop::DTime(dt)));
        }
        if let Ok(naive) = value.extract::<NaiveDateTime>() {
            return Ok(PyProp(Prop::DTime(naive.and_utc())));
        }
        Err(PyTypeError::new_err(format!(
            "Could not convert {value:?} to a datetime"
        )))
    }

    /// Construct a `Prop` holding a naive (timezone-unaware) datetime.
    ///
    /// A datetime with a tzinfo raises `TypeError`.
    ///
    /// Arguments:
    ///     value (datetime): a naive datetime.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn naive_datetime(value: NaiveDateTime) -> Self {
        PyProp(Prop::NDTime(value))
    }

    /// Construct a `Prop` holding a decimal of up to 38 significant digits, with a scale of at most 38.
    ///
    /// Arguments:
    ///     value (Decimal | str | int | float): the value to wrap. Strings must
    ///         parse as a decimal. A float is read through its shortest repr, as
    ///         `Decimal(str(value))`, so `0.1` gives `Decimal("0.1")`; pass a string or
    ///         `decimal.Decimal` for more digits than a float holds.
    ///
    /// Returns:
    ///     Prop: The typed property value.
    #[staticmethod]
    pub fn decimal(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        let bd = if value.is_instance(decimal_cls(value.py())?)? {
            // decimal.Decimal — go via its str representation for full precision.
            let s = value.str()?.to_cow()?.into_owned();
            BigDecimal::from_str(&s)
                .map_err(|_| PyTypeError::new_err(format!("Could not convert {s} to Decimal")))?
        } else if let Ok(i) = value.extract::<BigInt>() {
            BigDecimal::from(i)
        } else if let Ok(f) = value.extract::<f64>() {
            // the shortest digits that read back as `f`, not its exact binary expansion
            BigDecimal::from_str(&f.to_string())
                .map_err(|_| PyTypeError::new_err(format!("Could not convert {f} to Decimal")))?
        } else if let Ok(s) = value.extract::<&str>() {
            BigDecimal::from_str(s)
                .map_err(|_| PyTypeError::new_err(format!("Could not convert {s} to Decimal")))?
        } else {
            return Err(PyTypeError::new_err(format!(
                "Could not convert {:?} to Decimal",
                value
            )));
        };
        let prop = Prop::try_from_bd(bd)
            .map_err(|_| PyTypeError::new_err(format!("Decimal too large: {value:?}")))?;
        Ok(PyProp(prop))
    }

    /// Returns the `PropType` of the wrapped value.
    ///
    /// Returns:
    ///     PropType: The type of the wrapped value.
    pub fn dtype(&self) -> PropType {
        self.0.dtype()
    }

    pub fn __repr__(&self) -> String {
        format!("{}", self.0)
    }

    fn __hash__(&self) -> u64 {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let mut hasher = DefaultHasher::new();
        self.0.hash(&mut hasher);
        hasher.finish()
    }
}

// Manually implemented to make sure we don't end up with f32/i32/u32 from python ints/floats
impl<'py> FromPyObject<'_, 'py> for Prop {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(pyref) = ob.extract::<PyRef<PyProp>>() {
            return Ok(pyref.0.clone());
        }

        // pyo3's bool extraction also takes `numpy.bool_`, which `__index__` would read as an int
        if let Ok(b) = ob.extract::<bool>() {
            return Ok(Prop::Bool(b));
        }

        // a Python int is always an `I64`, so a key's type does not depend on the first value's size
        if ob.is_instance_of::<PyInt>() {
            return ob.extract().map(Prop::I64).map_err(|_| {
                PyTypeError::new_err(format!(
                    "Could not convert {ob:?} to Prop: an int must fit in i64, use Prop.u64() or \
                     Prop.decimal() for a larger value"
                ))
            });
        }

        if ob.is_instance(np_uint8(ob.py())?)? {
            return ob.extract().map(Prop::U8);
        }

        if ob.is_instance(np_uint16(ob.py())?)? {
            return ob.extract().map(Prop::U16);
        }

        if ob.is_instance(np_uint32(ob.py())?)? {
            return ob.extract().map(Prop::U32);
        }

        if ob.is_instance(np_uint64(ob.py())?)? {
            return ob.extract().map(Prop::U64);
        }

        if ob.is_instance(np_int32(ob.py())?)? {
            return ob.extract().map(Prop::I32);
        }

        if ob.is_instance(np_int64(ob.py())?)? {
            return ob.extract().map(Prop::I64);
        }

        if ob.is_instance(np_float32(ob.py())?)? {
            return ob.extract().map(Prop::F32);
        }

        if ob.is_instance(np_float64(ob.py())?)? {
            return ob.extract().map(Prop::F64);
        }

        if ob.is_instance(decimal_cls(ob.py())?)? {
            // this sits before f64, otherwise it will be picked up as f64
            let py_str = &ob.str()?;
            let rs_str = &py_str.to_cow()?;

            return BigDecimal::from_str(rs_str)
                .map_err(|_| {
                    PyTypeError::new_err(format!("Could not convert {} to Decimal", rs_str))
                })
                .and_then(|bd| {
                    Prop::try_from_bd(bd)
                        .map_err(|_| PyTypeError::new_err(format!("Decimal too large {}", rs_str)))
                });
        }

        if let Ok(v) = ob.cast::<PyFloat>() {
            return Ok(Prop::F64(v.value().into()));
        }

        if let Ok(d) = ob.extract() {
            return Ok(Prop::NDTime(d));
        }

        if let Ok(d) = ob.extract() {
            return Ok(Prop::DTime(d));
        }

        if let Ok(s) = ob.extract::<&str>() {
            return Ok(Prop::Str(s.into()));
        }

        if let Ok(arrow) = ob.extract::<PyArray>() {
            let (arr, _) = arrow.into_inner();
            return Ok(Prop::List(PropArray::Array(arr)));
        }

        if let Ok(list) = ob.extract::<Vec<Prop>>() {
            // a list's elements must share one type: find out here, where a TypeError is the
            // answer, rather than in PropArray::dtype(), where the mismatch is a panic
            let array = PropArray::try_from(list).map_err(|e| {
                PyTypeError::new_err(format!(
                    "Could not convert {:?} to Prop: list elements have mixed types, {:?} and {:?}",
                    ob, e.expected, e.actual
                ))
            })?;
            return Ok(Prop::List(array));
        }

        if let Ok(map) = ob.extract() {
            return Ok(Prop::Map(Arc::new(map)));
        }

        Err(PyTypeError::new_err(format!(
            "Could not convert {:?} of type {:?} to Prop",
            ob,
            ob.get_type()
        )))
    }
}

/// PropType provides access to the types used by Raphtory. They can be used to specify the data type of different properties,
/// which is especially useful if one wishes to cast some input column from one type to another during ingestion.
/// PropType can be used to define the schema in the various load_* functions used for data ingestion
/// (i.e. Graph.load_nodes(...)/Graph.load_edges(...) etc.)
#[pyclass(name = "PropType", frozen, module = "raphtory")]
pub struct PyPropType(pub PropType);

#[pymethods]
impl PyPropType {
    /// Unsigned 8-bit integer type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn u8() -> PropType {
        PropType::U8
    }

    /// Unsigned 16-bit integer type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn u16() -> PropType {
        PropType::U16
    }

    /// Unsigned 32-bit integer type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn u32() -> PropType {
        PropType::U32
    }

    /// Unsigned 64-bit integer type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn u64() -> PropType {
        PropType::U64
    }

    /// Signed 32-bit integer type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn i32() -> PropType {
        PropType::I32
    }

    /// Signed 64-bit integer type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn i64() -> PropType {
        PropType::I64
    }

    /// 32-bit float type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn f32() -> PropType {
        PropType::F32
    }

    /// 64-bit float type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn f64() -> PropType {
        PropType::F64
    }

    /// String type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn str() -> PropType {
        PropType::Str
    }

    /// Boolean type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn bool() -> PropType {
        PropType::Bool
    }

    /// Naive datetime type (timezone-unaware).
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn naive_datetime() -> PropType {
        PropType::NDTime
    }

    /// Datetime type (timezone-aware).
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn datetime() -> PropType {
        PropType::DTime
    }

    /// Decimal type of up to 38 significant digits with a fixed scale (number of digits
    /// after the decimal point, at most 38).
    ///
    /// Arguments:
    ///     scale (int): the number of digits after the decimal point.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn decimal(scale: i64) -> PropType {
        PropType::Decimal { scale }
    }

    /// List type with a single element type.
    ///
    /// Arguments:
    ///     p (PropType): element type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn list(p: PropType) -> PropType {
        PropType::List(Box::new(p))
    }

    /// Map type with string keys and typed values.
    ///
    /// Arguments:
    ///     hash_map (dict[str, PropType]): mapping from key name to value type.
    ///
    /// Returns:
    ///     PropType: The property type.
    #[staticmethod]
    pub fn map(hash_map: IndexMap<String, PropType>) -> PropType {
        PropType::Map(Arc::new(hash_map))
    }

    fn __repr__(&self) -> String {
        format!("PropType.{}", self.0)
    }

    fn __str__(&self) -> String {
        format!("{:?}", self.0)
    }

    fn __eq__(&self, other: PropType) -> bool {
        self.0 == other
    }
}

impl<'py> IntoPyObject<'py> for PropType {
    type Target = PyPropType;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyPropType(self).into_pyobject(py)
    }
}

impl<'source> FromPyObject<'_, 'source> for PropType {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'source, PyAny>) -> PyResult<Self> {
        if let Ok(prop_type) = ob.cast::<PyPropType>() {
            Ok(prop_type.get().0.clone())
        } else if let Ok(prop_type_str) = ob.extract::<PyBackedStr>() {
            match prop_type_str.deref().to_ascii_lowercase().as_str() {
                "i64" | "int64" | "int" => Ok(PropType::I64),
                "i32" | "int32" => Ok(PropType::I32),
                "u64" | "uint64" => Ok(PropType::U64),
                "u32" | "uint32" => Ok(PropType::U32),
                "u16" | "uint16" => Ok(PropType::U16),
                "u8" | "uint8" => Ok(PropType::U8),
                "f64" | "float64" | "float" | "double" => Ok(PropType::F64),
                "f32" | "float32" => Ok(PropType::F32),
                "bool" | "boolean" => Ok(PropType::Bool),
                "str" | "string" | "utf8" => Ok(PropType::Str),
                "ndtime" | "naivedatetime" => Ok(PropType::NDTime),
                "dtime" | "datetimetz" | "datetime" => Ok(PropType::DTime),
                other => Err(PyTypeError::new_err(format!(
                    "Unknown type name '{other:?}'"
                ))),
            }
        } else if let Ok(py_datatype) = ob.extract::<PyDataType>() {
            data_type_as_prop_type(&py_datatype.into_inner())
                .map_err(|e| PyTypeError::new_err(format!("Unsupported Arrow DataType {:?}", e.0)))
        } else {
            Err(PyTypeError::new_err(
                "PropType must be a string or an instance of itself.",
            ))
        }
    }
}
