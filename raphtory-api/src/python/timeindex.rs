use crate::{
    core::{
        storage::timeindex::{AsTime, EventTime, TimeError},
        utils::time::{
            InputTime, IntoTime, ParseTimeError, TryIntoInputTime, TryIntoTime,
            TryIntoTimeNeedsEventId,
        },
    },
    python::repr::Repr,
};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, Utc};
use pyo3::{
    basic::CompareOp,
    exceptions::{PyRuntimeError, PyTypeError},
    prelude::*,
    types::{PyDate, PyDateAccess, PyDateTime, PyList, PyTuple},
};
use serde::Serialize;

impl<'py> IntoPyObject<'py> for EventTime {
    type Target = PyEventTime;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyEventTime::from(self).into_pyobject(py)
    }
}

impl<'source> FromPyObject<'_, 'source> for EventTime {
    type Error = PyErr;
    fn extract(time: Borrowed<'_, 'source, PyAny>) -> PyResult<Self> {
        InputTime::extract(time).map(|input_time| input_time.as_time())
    }
}

/// Components that can make an EventTime. They can be used as the event id as well.
/// Extract them from Python as individual components so we can support tuples for EventTime.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub struct EventTimeComponent {
    component: i64,
}

impl IntoTime for EventTimeComponent {
    fn into_time(self) -> EventTime {
        EventTime::from(self.component)
    }
}

impl TryIntoTimeNeedsEventId for EventTimeComponent {}

impl EventTimeComponent {
    pub fn new(component: i64) -> Self {
        Self { component }
    }

    pub fn t(&self) -> i64 {
        self.component
    }
}

impl<'source> FromPyObject<'_, 'source> for EventTimeComponent {
    type Error = PyErr;
    fn extract(component: Borrowed<'_, 'source, PyAny>) -> PyResult<Self> {
        extract_time_index_component(component).map_err(|e| match e {
            ParsingError::Matched(err) => err,
            ParsingError::Unmatched => {
                let message = format!(
                    "Time component '{component:?}' must be a str, datetime, float, or an integer."
                );
                PyTypeError::new_err(message)
            }
        })
    }
}
enum ParsingError {
    Matched(PyErr),
    Unmatched,
}

fn extract_time_index_component(
    component: Borrowed<'_, '_, PyAny>,
) -> Result<EventTimeComponent, ParsingError> {
    if let Ok(string) = component.extract::<String>() {
        let timestamp = string.as_str();
        let parsing_result = timestamp.try_into_time().or_else(|e| {
            parse_email_timestamp(timestamp).map_err(|_| ParsingError::Matched(e.into()))
        })?;
        return Ok(EventTimeComponent::new(parsing_result.0));
    }
    if let Ok(number) = component.extract::<i64>() {
        return Ok(EventTimeComponent::new(number));
    }
    if let Ok(float_time) = component.extract::<f64>() {
        // seconds since Unix epoch as returned by python `timestamp`
        let float_ms = float_time * 1000.0;
        let float_ms_trunc = float_ms.round();
        let rel_err = (float_ms - float_ms_trunc).abs() / (float_ms.abs() + f64::EPSILON);
        if rel_err > 4.0 * f64::EPSILON {
            return Err(ParsingError::Matched(PyRuntimeError::new_err(
                "Float timestamps with more than millisecond precision are not supported.",
            )));
        }
        return Ok(EventTimeComponent::new(float_ms_trunc as i64));
    }
    if let Ok(parsed_datetime) = component.extract::<DateTime<FixedOffset>>() {
        return Ok(EventTimeComponent::new(parsed_datetime.timestamp_millis()));
    }
    if let Ok(parsed_datetime) = component.extract::<NaiveDateTime>() {
        // Important, this is needed to prevent inconsistencies by ensuring that naive DateTime objects are always treated as UTC and not local time.
        // EventId and History objects use UTC so everything should be extracted as UTC.
        return Ok(EventTimeComponent::new(
            parsed_datetime.and_utc().timestamp_millis(),
        ));
    }
    if let Ok(py_datetime) = component.cast::<PyDateTime>() {
        let time = (py_datetime
            .call_method0("timestamp")
            .map_err(ParsingError::Matched)?
            .extract::<f64>()
            .map_err(ParsingError::Matched)?
            * 1000.0) as i64;
        return Ok(EventTimeComponent::new(time));
    }
    // NaiveDate/Date checks come after all the DateTime checks to avoid a type matching Date/NaiveDate
    // when it can match PyDateTime/NaiveDatetime/DateTime<FixedOffset>, which potentially have time/timezone information
    if let Ok(naive_date) = component.extract::<NaiveDate>() {
        let naive_dt = naive_date.and_hms_opt(0, 0, 0).ok_or_else(|| {
            ParsingError::Matched(PyRuntimeError::new_err(format!(
                "Failed to ingest date: {naive_date}"
            )))
        })?;
        return Ok(EventTimeComponent::new(
            naive_dt.and_utc().timestamp_millis(),
        ));
    }
    if let Ok(py_date) = component.cast::<PyDate>() {
        let year: i32 = py_date.get_year();
        let month: u32 = py_date.get_month() as u32;
        let day: u32 = py_date.get_day() as u32;

        let naive_dt = NaiveDate::from_ymd_opt(year, month, day)
            .ok_or_else(|| {
                ParsingError::Matched(PyRuntimeError::new_err(format!(
                    "Failed to ingest date: {year}-{month}-{day}"
                )))
            })?
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| {
                ParsingError::Matched(PyRuntimeError::new_err(format!(
                    "Failed to construct datetime internally: {year}-{month}-{day}"
                )))
            })?;
        return Ok(EventTimeComponent::new(
            naive_dt.and_utc().timestamp_millis(),
        ));
    }
    Err(ParsingError::Unmatched)
}

fn parse_email_timestamp(timestamp: &str) -> PyResult<EventTime> {
    Python::attach(|py| {
        let email_utils = PyModule::import(py, "email.utils")?;
        let datetime = email_utils.call_method1("parsedate_to_datetime", (timestamp,))?;
        let py_seconds = datetime.call_method1("timestamp", ())?;
        let seconds = py_seconds.extract::<f64>()?;
        Ok(EventTime::from(seconds as i64 * 1000))
    })
}

/// Raphtory's EventTime.
/// Represents a unique timepoint in the graph's history as (timestamp, event_id).
///
/// - timestamp: Number of milliseconds since the Unix epoch.
/// - event_id: ID used for ordering between equal timestamps.
///
/// Unless specified manually, the event ids are generated automatically by Raphtory to
/// maintain a unique ordering of events.
/// EventTime can be converted into a timestamp or a Python datetime, and compared
/// either by timestamp (against ints/floats/datetimes/strings), by tuple of (timestamp, event_id),
/// or against another EventTime.
///
/// Arguments:
///     timestamp (int | float | datetime | str): A time input convertible to an EventTime.
///     event_id (int | float | datetime | str | None): Optionally, specify the event id. Defaults to None.
#[pyclass(name = "EventTime", module = "raphtory", frozen, from_py_object)]
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Ord, PartialOrd, Eq)]
pub struct PyEventTime {
    time: EventTime,
}

impl PyEventTime {
    pub fn inner(&self) -> EventTime {
        self.time
    }

    pub fn new(time: EventTime) -> Self {
        Self { time }
    }

    pub const MIN: PyEventTime = PyEventTime {
        time: EventTime::MIN,
    };
    pub const MAX: PyEventTime = PyEventTime {
        time: EventTime::MAX,
    };
}

#[pymethods]
impl PyEventTime {
    /// Returns the UTC datetime representation of this EventTime's timestamp.
    ///
    /// Returns:
    ///     datetime: The UTC datetime.
    ///
    /// Raises:
    ///     RuntimeError: If a timestamp is outside the range `datetime` supports.
    #[getter]
    pub fn dt(&self) -> Result<DateTime<Utc>, TimeError> {
        self.time.dt()
    }

    /// Returns the event id used to order events within the same timestamp.
    ///
    /// Returns:
    ///     int: The event id.
    #[getter]
    pub fn event_id(&self) -> usize {
        self.time.i()
    }

    /// Returns the timestamp in milliseconds since the Unix epoch.
    ///
    /// Returns:
    ///     int: Milliseconds since the Unix epoch.
    #[getter]
    pub fn t(&self) -> i64 {
        self.time.t()
    }

    /// Return this entry as a tuple of (timestamp, event_id), where the timestamp is in milliseconds.
    ///
    /// Returns:
    ///     tuple[int,int]: (timestamp, event_id).
    #[getter]
    pub fn as_tuple(&self) -> (i64, usize) {
        self.time.as_tuple()
    }

    pub fn __richcmp__(&self, other: &Bound<PyAny>, op: CompareOp) -> PyResult<bool> {
        // extract TimeIndexComponent first. If we're dealing with a single i64 (or something that can be converted to an i64), we only compare timestamps
        if let Ok(component) = other.extract::<EventTimeComponent>() {
            match op {
                CompareOp::Eq => Ok(self.t() == component.t()),
                CompareOp::Ne => Ok(self.t() != component.t()),
                CompareOp::Gt => Ok(self.t() > component.t()),
                CompareOp::Lt => Ok(self.t() < component.t()),
                CompareOp::Ge => Ok(self.t() >= component.t()),
                CompareOp::Le => Ok(self.t() <= component.t()),
            }
        // If an EventTime was passed, we then compare the event id
        } else if let Ok(time_index) = other.extract::<EventTime>() {
            match op {
                CompareOp::Eq => Ok(self.time == time_index),
                CompareOp::Ne => Ok(self.time != time_index),
                CompareOp::Gt => Ok(self.time > time_index),
                CompareOp::Lt => Ok(self.time < time_index),
                CompareOp::Ge => Ok(self.time >= time_index),
                CompareOp::Le => Ok(self.time <= time_index),
            }
        // Support comparison with Option<EventTime> type
        } else if let Ok(opt_event_time) = other.extract::<PyOptionalEventTime>() {
            match opt_event_time.inner {
                Some(other_time) => match op {
                    CompareOp::Eq => Ok(self.time == other_time),
                    CompareOp::Ne => Ok(self.time != other_time),
                    CompareOp::Gt => Ok(self.time > other_time),
                    CompareOp::Lt => Ok(self.time < other_time),
                    CompareOp::Ge => Ok(self.time >= other_time),
                    CompareOp::Le => Ok(self.time <= other_time),
                },
                None => match op {
                    CompareOp::Eq => Ok(false),
                    CompareOp::Ne => Ok(true),
                    CompareOp::Gt | CompareOp::Ge => Ok(true),
                    CompareOp::Lt | CompareOp::Le => Ok(false),
                },
            }
        } else {
            Err(PyTypeError::new_err("Unsupported comparison: EventTime can only be compared with a str, datetime, float, integer, a tuple/list of two of those types, or another EventTime."))
        }
    }

    pub fn __repr__(&self) -> String {
        self.time.to_string()
    }

    // hash the timestamp as Python hashes the int, so `t == 5` agrees with `hash(t) == hash(5)`
    pub fn __hash__(&self, py: Python<'_>) -> PyResult<isize> {
        self.t().into_pyobject(py)?.hash()
    }

    pub fn __int__(&self) -> i64 {
        self.t()
    }

    /// Creates a new EventTime.
    ///
    /// Arguments:
    ///     timestamp (int | float | datetime | str): A time input convertible to an EventTime.
    ///     event_id (int | float | datetime | str | None): Optionally, specify the event id. Defaults to 0.
    ///
    /// Returns:
    ///     EventTime:
    #[new]
    #[pyo3(signature = (timestamp, event_id=None))]
    pub fn py_new(timestamp: EventTimeComponent, event_id: Option<EventTimeComponent>) -> Self {
        let event_id = event_id.map(|t| t.t() as usize).unwrap_or(0);
        Self {
            time: EventTime::new(timestamp.t(), event_id),
        }
    }
}

impl IntoTime for PyEventTime {
    fn into_time(self) -> EventTime {
        self.time
    }
}

impl TryIntoInputTime for PyEventTime {
    fn try_into_input_time(self) -> Result<InputTime, ParseTimeError> {
        Ok(InputTime::Indexed(self.t(), self.event_id()))
    }
}

impl From<EventTime> for PyEventTime {
    fn from(time: EventTime) -> Self {
        Self { time }
    }
}

impl From<PyEventTime> for EventTime {
    fn from(value: PyEventTime) -> Self {
        value.inner()
    }
}

/// Raphtory’s optional EventTime type. Instances of OptionalEventTime may contain an EventTime, or be empty.
/// This is used for functions that may not return data (such as earliest_time and latest_time) because the data is unavailable.
///
/// If data is contained, OptionalEventTime instances can be used similarly to EventTime.
/// If empty, time operations (such as .t, .dt, .event_id) will return None.
/// An empty OptionalEventTime is considered smaller than (<) any EventTime or OptionalEventTime with data.
#[pyclass(
    name = "OptionalEventTime",
    module = "raphtory",
    frozen,
    from_py_object
)]
#[derive(Debug, Copy, Clone, Serialize, PartialEq, Ord, PartialOrd, Eq)]
pub struct PyOptionalEventTime {
    inner: Option<EventTime>,
}

impl Repr for PyOptionalEventTime {
    fn repr(&self) -> String {
        self.inner.repr()
    }
}

#[pymethods]
impl PyOptionalEventTime {
    /// Returns the timestamp in milliseconds since the Unix epoch if an EventTime is contained, or else None.
    ///
    /// Returns:
    ///     Optional[int]: Milliseconds since the Unix epoch.
    #[getter]
    pub fn t(&self) -> Option<i64> {
        self.inner.map(|t| t.t())
    }

    /// Returns the UTC datetime representation of this EventTime's timestamp if an EventTime is contained, or else None.
    ///
    /// Returns:
    ///     Optional[datetime]: The UTC datetime.
    ///
    /// Raises:
    ///     RuntimeError: If a timestamp is outside the range `datetime` supports.
    #[getter]
    pub fn dt(&self) -> PyResult<Option<DateTime<Utc>>> {
        self.inner.map(|t| t.dt().map_err(PyErr::from)).transpose()
    }

    /// Returns the event id used to order events within the same timestamp if an EventTime is contained, or else None.
    ///
    /// Returns:
    ///     Optional[int]: The event id.
    #[getter]
    pub fn event_id(&self) -> Option<usize> {
        self.inner.map(|t| t.i())
    }

    /// Returns true if the OptionalEventTime doesn't contain an EventTime.
    ///
    /// Returns:
    ///     bool: `True` if there is no EventTime.
    pub fn is_none(&self) -> bool {
        self.inner.is_none()
    }

    /// Returns true if the OptionalEventTime contains an EventTime.
    ///
    /// Returns:
    ///     bool: `True` if there is an EventTime.
    pub fn is_some(&self) -> bool {
        self.inner.is_some()
    }

    /// Returns the contained EventTime if it exists, or else None.
    ///
    /// Returns:
    ///     Optional[EventTime]: The EventTime, or `None` if there is none.
    pub fn get_event_time(&self) -> Option<EventTime> {
        self.inner
    }

    /// Return this entry as a tuple of (timestamp, event_id), where the timestamp is in milliseconds if an EventTime is contained, or else None.
    ///
    /// Returns:
    ///     Optional[tuple[int, int]]: (timestamp, event_id).
    #[getter]
    pub fn as_tuple(&self) -> Option<(i64, usize)> {
        self.inner.map(|t| t.as_tuple())
    }

    pub fn __bool__(&self) -> bool {
        self.inner.is_some()
    }

    pub fn __hash__(&self, py: Python<'_>) -> PyResult<isize> {
        match self.inner {
            Some(time) => time.t().into_pyobject(py)?.hash(),
            None => py.None().bind(py).hash(),
        }
    }

    // we assume None < Some(_)
    pub fn __richcmp__(&self, other: &Bound<PyAny>, op: CompareOp) -> PyResult<bool> {
        if other.is_none() {
            match op {
                CompareOp::Eq => Ok(self.inner.is_none()),
                CompareOp::Ne => Ok(self.inner.is_some()),
                CompareOp::Gt => Ok(self.inner.is_some()),
                CompareOp::Ge => Ok(true), // Some >= None (true) && None >= None (true)
                CompareOp::Lt => Ok(false),
                CompareOp::Le => Ok(self.inner.is_none()),
            }
        }
        // extract TimeIndexComponent first. If we're dealing with a single i64 (or something that can be converted to an i64), we only compare timestamps
        else if let Ok(component) = other.extract::<EventTimeComponent>() {
            match self.inner {
                Some(t) => match op {
                    CompareOp::Eq => Ok(t.t() == component.t()),
                    CompareOp::Ne => Ok(t.t() != component.t()),
                    CompareOp::Gt => Ok(t.t() > component.t()),
                    CompareOp::Lt => Ok(t.t() < component.t()),
                    CompareOp::Ge => Ok(t.t() >= component.t()),
                    CompareOp::Le => Ok(t.t() <= component.t()),
                },
                None => match op {
                    CompareOp::Eq => Ok(false),
                    CompareOp::Ne => Ok(true),
                    CompareOp::Lt | CompareOp::Le => Ok(true),
                    CompareOp::Gt | CompareOp::Ge => Ok(false),
                },
            }
        // If an EventTime was passed, we then compare the event id
        } else if let Ok(time_index) = other.extract::<EventTime>() {
            match self.inner {
                Some(t) => match op {
                    CompareOp::Eq => Ok(t == time_index),
                    CompareOp::Ne => Ok(t != time_index),
                    CompareOp::Gt => Ok(t > time_index),
                    CompareOp::Lt => Ok(t < time_index),
                    CompareOp::Ge => Ok(t >= time_index),
                    CompareOp::Le => Ok(t <= time_index),
                },
                None => match op {
                    CompareOp::Eq => Ok(false),
                    CompareOp::Ne => Ok(true),
                    CompareOp::Lt | CompareOp::Le => Ok(true),
                    CompareOp::Gt | CompareOp::Ge => Ok(false),
                },
            }
        } else if let Ok(opt_event_time) = other.extract::<PyOptionalEventTime>() {
            match op {
                CompareOp::Eq => Ok(self.inner == opt_event_time.inner),
                CompareOp::Ne => Ok(self.inner != opt_event_time.inner),
                CompareOp::Gt => Ok(self.inner > opt_event_time.inner),
                CompareOp::Lt => Ok(self.inner < opt_event_time.inner),
                CompareOp::Ge => Ok(self.inner >= opt_event_time.inner),
                CompareOp::Le => Ok(self.inner <= opt_event_time.inner),
            }
        } else {
            Err(PyTypeError::new_err("Unsupported comparison: EventTime can only be compared with a str, datetime, float, integer, a tuple/list of two of those types, or another EventTime."))
        }
    }

    pub fn __repr__(&self) -> String {
        self.repr()
    }
}

impl From<Option<EventTime>> for PyOptionalEventTime {
    fn from(value: Option<EventTime>) -> Self {
        Self { inner: value }
    }
}

impl From<PyOptionalEventTime> for Option<EventTime> {
    fn from(value: PyOptionalEventTime) -> Self {
        value.inner
    }
}

impl<'source> FromPyObject<'_, 'source> for InputTime {
    type Error = PyErr;
    fn extract(input: Borrowed<'_, 'source, PyAny>) -> PyResult<Self> {
        if let Ok(py_time) = input.cast::<PyEventTime>() {
            return Ok(py_time.get().try_into_input_time()?);
        } else if let Ok(opt_py_time) = input.extract::<PyOptionalEventTime>() {
            return match opt_py_time.inner {
                Some(t) => Ok(t.try_into_input_time()?),
                None => Err(PyTypeError::new_err("OptionalEventTime is None")),
            };
        }
        // Handle list/tuple case: [timestamp, event_id]
        if input.cast::<PyTuple>().is_ok() || input.cast::<PyList>().is_ok() {
            let py = input.py();
            if let Ok(items) = input.extract::<Vec<Py<PyAny>>>() {
                let len = items.len();
                if len != 2 {
                    return Err(PyTypeError::new_err(format!(
                        "List/tuple for time input must have exactly 2 elements [timestamp, event_id], got {} elements.",
                        len
                    )));
                }
                let first = items[0].bind_borrowed(py);
                let second = items[1].bind_borrowed(py);
                let first_entry = extract_time_index_component(first).map_err(|e| match e {
                    ParsingError::Matched(err) => err,
                    ParsingError::Unmatched => {
                        let message = format!("Time component '{first:?}' must be a str, datetime, float, or an integer.");
                        PyTypeError::new_err(message)
                    }
                })?;
                let second_entry = extract_time_index_component(second).map_err(|e| match e {
                    ParsingError::Matched(err) => err,
                    ParsingError::Unmatched => {
                        let message = format!("Time component '{second:?}' must be a str, datetime, float, or an integer.");
                        PyTypeError::new_err(message)
                    }
                })?;
                return Ok(InputTime::Indexed(
                    first_entry.t(),
                    second_entry.t() as usize,
                ));
            }
        }
        // allow errors from EventTimeComponent extraction to pass through (except if no type has matched at all)
        match extract_time_index_component(input) {
            Ok(component) => Ok(InputTime::Simple(component.t())),
            Err(ParsingError::Matched(err)) => Err(err),
            Err(ParsingError::Unmatched) => {
                let message = format!("Time '{input:?}' must be a str, datetime, float, integer, or a tuple/list of two of those types.");
                Err(PyTypeError::new_err(message))
            }
        }
    }
}

impl From<TimeError> for PyErr {
    fn from(err: TimeError) -> Self {
        PyRuntimeError::new_err(err.to_string())
    }
}
