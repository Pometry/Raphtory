use crate::{
    db::api::{
        properties::{
            dyn_props::{DynTemporalProperties, DynTemporalProperty},
            internal::InternalPropertiesOps,
            TemporalProperties, TemporalPropertyView,
        },
        state::{GenericNodeState, NodeStateOps},
        view::{
            history::History,
            internal::{DynamicGraph, Static},
            NodeViewOps,
        },
    },
    prelude::EdgeViewOps,
    python::{
        graph::{
            history::{HistoryIterable, NestedHistoryIterable, PyHistory},
            node_state::PyOutputNodeState,
            properties::{CollectionOf, PyPropValueList, PyPropValueListList},
        },
        types::{
            iterable::Iterable,
            repr::{iterator_dict_repr, iterator_repr, Repr},
            wrappers::{
                iterables::{NestedUsizeIterable, PropIterable, UsizeIterable},
                iterators::PyBorrowingIterator,
                prop::{PropHistItems, PropValue},
            },
        },
        utils::{table_stream, NumpyArray, PyGenericIterator},
    },
};
use indexmap::IndexMap;
use itertools::Itertools;
use pyo3::{
    exceptions::{PyKeyError, PyTypeError},
    prelude::*,
    types::PyCapsule,
    Borrowed,
};
use raphtory_api::core::{
    entities::properties::prop::{Prop, PropUntagged},
    storage::{
        arc_str::ArcStr,
        timeindex::{AsTime, EventTime},
    },
    utils::generalised_reduce,
};
use std::{collections::HashMap, ops::Deref, sync::Arc};

impl<P: Into<DynTemporalProperties>> From<P> for PyTemporalProperties {
    fn from(value: P) -> Self {
        Self {
            props: value.into(),
        }
    }
}

#[derive(PartialEq)]
pub struct PyTemporalPropsCmp(HashMap<ArcStr, PyTemporalPropCmp>);

impl From<HashMap<ArcStr, PyTemporalPropCmp>> for PyTemporalPropsCmp {
    fn from(value: HashMap<ArcStr, PyTemporalPropCmp>) -> Self {
        Self(value)
    }
}

impl From<&PyTemporalProperties> for PyTemporalPropsCmp {
    fn from(value: &PyTemporalProperties) -> Self {
        Self(
            value
                .props
                .iter_filtered()
                .map(|(k, v)| (k.clone(), v.into()))
                .collect(),
        )
    }
}

impl<'py> FromPyObject<'_, 'py> for PyTemporalPropsCmp {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(v) = ob.extract::<PyRef<PyTemporalProperties>>() {
            Ok(PyTemporalPropsCmp::from(v.deref()))
        } else if let Ok(v) = ob.extract::<HashMap<ArcStr, PyTemporalPropCmp>>() {
            Ok(PyTemporalPropsCmp::from(v))
        } else {
            Err(PyTypeError::new_err("cannot compare"))
        }
    }
}

/// A view of the temporal properties of an entity
#[pyclass(name = "TemporalProperties", module = "raphtory", frozen)]
pub struct PyTemporalProperties {
    props: DynTemporalProperties,
}

py_eq!(PyTemporalProperties, PyTemporalPropsCmp);

#[pymethods]
impl PyTemporalProperties {
    /// List the available property keys.
    ///
    /// Returns:
    ///     list[str]: The keys.
    fn keys(&self) -> Vec<ArcStr> {
        self.props.iter_filtered().map(|(key, _)| key).collect()
    }

    /// List the values of the properties
    ///
    /// Arguments:
    ///     keys (list[str], optional): restrict the result to these names, in
    ///         the given order. Defaults to every key, in `keys()` order.
    ///
    /// Returns:
    ///     list[TemporalProperty]: the list of property views
    #[pyo3(signature = (keys = None))]
    fn values(&self, keys: Option<Vec<String>>) -> Vec<DynTemporalProperty> {
        match keys {
            Some(keys) => keys
                .iter()
                .filter_map(|k| self.props.get(k.as_str()))
                .collect(),
            None => self.props.iter_filtered().map(|(_, value)| value).collect(),
        }
    }

    /// List the property keys together with the corresponding values
    ///
    /// Returns:
    ///     List[Tuple[str, TemporalProperty]]: The `(key, value)` pairs.
    fn items(&self) -> Vec<(ArcStr, DynTemporalProperty)> {
        self.props.iter_filtered().collect()
    }

    /// Get the latest value of all properties
    ///
    /// Returns:
    ///     dict[str, PropValue]: the mapping of property keys to latest values
    fn latest(&self) -> HashMap<ArcStr, Prop> {
        self.props.iter_latest().collect()
    }

    /// Get the histories of all properties
    ///
    /// Returns:
    ///     dict[str, list[Tuple[EventTime, PropValue]]]: the mapping of property keys to histories
    fn histories(&self) -> HashMap<ArcStr, Vec<(EventTime, Prop)>> {
        self.props
            .iter()
            .map(|(k, v)| (k.clone(), v.iter().collect()))
            .collect()
    }

    /// Get property value for `key`
    ///
    /// Returns:
    ///     TemporalProperty: the property view
    ///
    /// Raises:
    ///     KeyError: if property `key` does not exist
    fn __getitem__(&self, key: &str) -> PyResult<DynTemporalProperty> {
        self.get(key).ok_or(PyKeyError::new_err("No such property"))
    }

    /// Get property value for `key` if it exists.
    ///
    /// Arguments:
    ///     key (str): the name of the property.
    ///
    /// Returns:
    ///     TemporalProperty: the property view if it exists, otherwise `None`
    fn get(&self, key: &str) -> Option<DynTemporalProperty> {
        // Fixme: Add option to specify default?
        self.props.get(key)
    }

    /// Iterator over property keys
    fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    /// Check if property `key` exists
    fn __contains__(&self, key: &str) -> bool {
        self.props.get(key).filter(|v| !v.is_empty()).is_some()
    }

    /// The number of properties
    fn __len__(&self) -> usize {
        self.keys().len()
    }

    fn __repr__(&self) -> String {
        self.props.repr()
    }
}

/// A view of a temporal property
#[pyclass(name = "TemporalProperty", module = "raphtory", frozen)]
pub struct PyTemporalProp {
    pub prop: DynTemporalProperty,
}

#[derive(Clone, PartialEq)]
pub struct PyTemporalPropCmp(Vec<(i64, Prop)>);

impl<'py> FromPyObject<'_, 'py> for PyTemporalPropCmp {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(sp) = ob.extract::<PyRef<PyTemporalProp>>() {
            Ok(sp.deref().into())
        } else if let Ok(m) = ob.extract::<Vec<(i64, Prop)>>() {
            Ok(Self(m))
        } else {
            Err(PyTypeError::new_err("not comparable"))
        }
    }
}

impl From<&PyTemporalProp> for PyTemporalPropCmp {
    fn from(value: &PyTemporalProp) -> Self {
        Self(value.prop.iter().map(|(t, p)| (t.t(), p)).collect())
    }
}

impl From<Vec<(i64, Prop)>> for PyTemporalPropCmp {
    fn from(value: Vec<(i64, Prop)>) -> Self {
        Self(value)
    }
}

impl From<Vec<(EventTime, Prop)>> for PyTemporalPropCmp {
    fn from(value: Vec<(EventTime, Prop)>) -> Self {
        Self(value.into_iter().map(|(t, p)| (t.t(), p)).collect())
    }
}

impl From<DynTemporalProperty> for PyTemporalPropCmp {
    fn from(value: DynTemporalProperty) -> Self {
        PyTemporalPropCmp(value.iter().map(|(t, p)| (t.0, p)).collect())
    }
}

py_eq!(PyTemporalProp, PyTemporalPropCmp);

#[pymethods]
impl PyTemporalProp {
    /// Returns a history object which contains time entries for when the property was updated.
    ///
    /// Returns:
    ///     History: The update history.
    #[getter]
    pub fn history(&self) -> PyHistory {
        self.prop.history().into()
    }

    /// Get the property values for each update.
    ///
    /// Returns:
    ///     NDArray: a numpy array of values, one per update.
    pub fn values(&self) -> NumpyArray {
        self.prop.values().collect()
    }

    /// List update times and corresponding property values.
    ///
    /// Returns:
    ///     List[Tuple[EventTime, PropValue]]: The `(time, value)` pairs.
    pub fn items(&self) -> Vec<(EventTime, Prop)> {
        self.prop.iter().collect()
    }

    /// List of unique property values.
    ///
    /// Returns:
    ///     List[PropValue]: The distinct values.
    pub fn unique(&self) -> Vec<Prop> {
        self.prop.unique()
    }

    /// List of ordered deduplicated property values.
    ///
    /// Each run of equal consecutive values is collapsed into one entry.
    ///
    /// Arguments:
    ///     latest_time (bool): If True, each run is reported at its last time, otherwise at its first time.
    ///
    /// Returns:
    ///     List[Tuple[EventTime, PropValue]]: The `(time, value)` pairs that remain.
    pub fn ordered_dedupe(&self, latest_time: bool) -> Vec<(EventTime, Prop)> {
        self.prop.ordered_dedupe(latest_time)
    }

    /// Iterate over items.
    ///
    /// Returns:
    ///     PyBorrowingIterator:
    pub fn __iter__(&self) -> PyBorrowingIterator {
        py_borrowing_iter!(self.prop.clone(), DynTemporalProperty, |inner| inner.iter())
    }
    /// Get the value of the property at a specified time.
    ///
    /// Arguments:
    ///     t (TimeInput): time
    ///
    /// Returns:
    ///     Optional[PropValue]: The value at that time, or `None` if there is none.
    pub fn at(&self, t: EventTime) -> Option<Prop> {
        self.prop.at(t)
    }
    /// Get the latest value of the property.
    ///
    /// Returns:
    ///     Optional[PropValue]: The latest value, or `None` if there is none.
    pub fn value(&self) -> Option<Prop> {
        self.prop.latest()
    }

    /// Compute the sum of all property values.
    ///
    /// Returns:
    ///     PropValue: The sum of all property values.
    pub fn sum(&self) -> Option<Prop> {
        self.prop.sum()
    }

    /// Find the minimum property value and its associated time.
    ///
    /// Returns:
    ///     Tuple[EventTime, PropValue]: A tuple containing the time and the minimum property value.
    pub fn min(&self) -> Option<(EventTime, Prop)> {
        self.prop.min()
    }

    /// Find the maximum property value and its associated time.
    ///
    /// Returns:
    ///     Tuple[EventTime, PropValue]: A tuple containing the time and the maximum property value.
    pub fn max(&self) -> Option<(EventTime, Prop)> {
        self.prop.max()
    }

    /// Count the number of properties.
    ///
    /// Returns:
    ///     int: The number of properties.
    pub fn count(&self) -> usize {
        self.prop.count()
    }

    /// Compute the average of all property values. Alias for mean().
    ///
    /// Returns:
    ///     PropValue: The average of each property values, or None if count is zero.
    pub fn average(&self) -> Option<Prop> {
        self.prop.average()
    }

    /// Compute the mean of all property values.
    ///
    /// Returns:
    ///     PropValue: The mean of each property values, or None if count is zero.
    pub fn mean(&self) -> Option<Prop> {
        self.prop.mean()
    }

    /// Compute the median of all property values.
    ///
    /// Returns:
    ///     Tuple[EventTime, PropValue]: A tuple containing the time and the median property value, or None if empty
    pub fn median(&self) -> Option<(EventTime, Prop)> {
        self.prop.median()
    }

    pub fn __repr__(&self) -> String {
        self.prop.repr()
    }
}

impl<P: InternalPropertiesOps + Send + Sync + Clone + 'static> From<TemporalPropertyView<P>>
    for PyTemporalProp
{
    fn from(value: TemporalPropertyView<P>) -> Self {
        Self {
            prop: TemporalPropertyView {
                id: value.id,
                props: Arc::new(value.props),
            },
        }
    }
}

impl<'py, P: InternalPropertiesOps + Clone + Send + Sync + 'static + Static> IntoPyObject<'py>
    for TemporalProperties<P>
{
    type Target = PyTemporalProperties;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyTemporalProperties::from(self).into_pyobject(py)
    }
}

impl<'py> IntoPyObject<'py> for TemporalProperties<DynamicGraph> {
    type Target = PyTemporalProperties;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyTemporalProperties::from(self).into_pyobject(py)
    }
}

impl<'py> IntoPyObject<'py> for DynTemporalProperties {
    type Target = PyTemporalProperties;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyTemporalProperties::from(self).into_pyobject(py)
    }
}

impl<P: InternalPropertiesOps + Clone> Repr for TemporalProperties<P> {
    fn repr(&self) -> String {
        format!(
            "TemporalProperties({{{}}})",
            iterator_dict_repr(self.iter_filtered())
        )
    }
}

impl<P: InternalPropertiesOps + Clone> Repr for TemporalPropertyView<P> {
    fn repr(&self) -> String {
        format!("TemporalProperty({})", iterator_repr(self.iter()))
    }
}

impl Repr for PyTemporalProp {
    fn repr(&self) -> String {
        self.prop.repr()
    }
}

impl Repr for PyTemporalProperties {
    fn repr(&self) -> String {
        self.props.repr()
    }
}

impl<'py, P: InternalPropertiesOps + Send + Sync + Clone + 'static> IntoPyObject<'py>
    for TemporalPropertyView<P>
{
    type Target = PyTemporalProp;
    type Output = <Self::Target as IntoPyObject<'py>>::Output;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyTemporalProp::from(self).into_pyobject(py)
    }
}

/// A lazy list of temporal property views, one per entity.
///
/// It can also be read as a table of updates through the Arrow PyCapsule interface, for example
/// with `pyarrow.table(g.nodes.properties.temporal)`, and loaded into a graph with `load_nodes` or
/// `load_edges`.
#[pyclass(frozen, module = "raphtory")]
pub struct PyTemporalPropsList {
    properties: Iterable<DynTemporalProperties, PyTemporalProperties>,
    collection: CollectionOf,
}

impl PyTemporalPropsList {
    pub(crate) fn new(collection: CollectionOf) -> Self {
        let name = "PyTemporalPropsList";
        let properties = match collection.clone() {
            CollectionOf::Nodes(nodes) => Iterable::new(name, move || {
                nodes
                    .properties()
                    .into_iter_values()
                    .map(|props| props.temporal())
            }),
            CollectionOf::Path(path) => Iterable::new(name, move || {
                path.properties().map(|props| props.temporal())
            }),
            CollectionOf::Edges(edges) => Iterable::new(name, move || {
                edges.properties().map(|props| props.temporal())
            }),
        };
        Self {
            properties,
            collection,
        }
    }
}

impl Deref for PyTemporalPropsList {
    type Target = Iterable<DynTemporalProperties, PyTemporalProperties>;

    fn deref(&self) -> &Self::Target {
        &self.properties
    }
}

impl Repr for PyTemporalPropsList {
    fn repr(&self) -> String {
        format!(
            "TemporalProperties({{{}}})",
            iterator_dict_repr(self.items().into_iter())
        )
    }
}

#[derive(PartialEq)]
pub struct PyTemporalPropsListCmp(HashMap<ArcStr, PyTemporalPropListCmp>);

impl From<&PyTemporalPropsList> for PyTemporalPropsListCmp {
    fn from(value: &PyTemporalPropsList) -> Self {
        Self(
            value
                .items()
                .into_iter()
                .map(|(k, v)| (k, v.into()))
                .collect(),
        )
    }
}

impl From<HashMap<ArcStr, PyTemporalPropListCmp>> for PyTemporalPropsListCmp {
    fn from(value: HashMap<ArcStr, PyTemporalPropListCmp>) -> Self {
        Self(value)
    }
}

impl<'py> FromPyObject<'_, 'py> for PyTemporalPropsListCmp {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(v) = ob.extract::<PyRef<PyTemporalPropsList>>() {
            Ok(PyTemporalPropsListCmp::from(v.deref()))
        } else if let Ok(v) = ob.extract::<HashMap<ArcStr, PyTemporalPropListCmp>>() {
            Ok(PyTemporalPropsListCmp::from(v))
        } else {
            Err(PyTypeError::new_err("cannot compare"))
        }
    }
}

py_eq!(PyTemporalPropsList, PyTemporalPropsListCmp);

#[pymethods]
impl PyTemporalPropsList {
    /// Property keys present across the underlying entities.
    ///
    /// Returns:
    ///     list[str]: The keys.
    fn keys(&self) -> Vec<ArcStr> {
        self.iter()
            .next()
            .map(|p| p.keys().collect())
            .unwrap_or_default()
    }

    /// Per-key list of temporal property views.
    ///
    /// Returns:
    ///     list[PyTemporalPropList]: The values, in key order.
    fn values(&self) -> Vec<PyTemporalPropList> {
        self.keys()
            .into_iter()
            .map(|k| self.get(k).expect("key exists"))
            .collect()
    }

    /// Pairs of `(key, temporal property list)` for every property key.
    ///
    /// Returns:
    ///     list[tuple[str, PyTemporalPropList]]: The `(key, value)` pairs.
    fn items(&self) -> Vec<(ArcStr, PyTemporalPropList)> {
        self.keys().into_iter().zip(self.values()).collect()
    }

    /// Latest value of each property across the underlying entities.
    ///
    /// Returns:
    ///     dict[str, PyPropValueList]: The latest values, keyed by property name.
    fn latest(&self) -> HashMap<ArcStr, PyPropValueList> {
        let builder = self.builder.clone();
        self.keys()
            .into_iter()
            .map(move |k| {
                let builder = builder.clone();
                let nk = k.clone();
                (
                    k,
                    (move || {
                        let nk = nk.clone();
                        builder().map(move |p| p.get(nk.as_ref()).and_then(|v| v.latest()))
                    })
                    .into(),
                )
            })
            .collect()
    }

    /// Full update history of each property across the underlying entities.
    ///
    /// Returns:
    ///     dict[str, PyPropHistItemsList]: The update histories, keyed by property name.
    fn histories(&self) -> HashMap<ArcStr, PyPropHistItemsList> {
        self.keys()
            .into_iter()
            .map(|k| {
                let kk = k.clone();
                let builder = self.builder.clone();
                let v = (move || {
                    let kk = kk.clone();
                    builder().map(move |p| {
                        p.get(kk.as_ref())
                            .map(|v| v.iter().collect::<Vec<_>>())
                            .unwrap_or_default()
                    })
                })
                .into();
                (k, v)
            })
            .collect()
    }

    fn __getitem__(&self, key: ArcStr) -> PyResult<PyTemporalPropList> {
        self.get(key).ok_or(PyKeyError::new_err("unknown property"))
    }

    fn __contains__(&self, key: &str) -> bool {
        self.iter().next().is_some_and(|p| p.contains(key))
    }

    fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    fn __repr__(&self) -> String {
        self.repr()
    }

    /// Look up a temporal property by key.
    ///
    /// Arguments:
    ///     key (str): property key.
    ///
    /// Returns:
    ///     Optional[PyTemporalPropList]: The value for the key, or `None` if the key is missing.
    fn get(&self, key: ArcStr) -> Option<PyTemporalPropList> {
        self.__contains__(&key).then(|| {
            let builder = self.builder.clone();
            let key = key.clone();
            (move || {
                let key = key.clone();
                builder().map(move |p| p.get(&key))
            })
            .into()
        })
    }

    /// Export every update as an Arrow table through the Arrow PyCapsule interface.
    ///
    /// The columns are those of the updates table of `Nodes.to_arrow()` or `Edges.to_arrow()`,
    /// with "_timestamp" in milliseconds since the epoch.
    ///
    /// Arguments:
    ///     requested_schema (object | None): A PyCapsule holding a C ArrowSchema to cast the table to, if the columns can be cast to it.
    ///
    /// Returns:
    ///     object: A PyCapsule holding a C ArrowArrayStream.
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let table = py.detach(|| self.collection.updates_arrow_table(false))?;
        table_stream(py, table, requested_schema)
    }
}

pub struct OptionPyTemporalProp(Option<PyTemporalProp>);

#[derive(PartialEq, FromPyObject, Clone)]
pub struct OptionPyTemporalPropCmp(Option<PyTemporalPropCmp>);

impl From<Option<DynTemporalProperty>> for OptionPyTemporalPropCmp {
    fn from(value: Option<DynTemporalProperty>) -> Self {
        OptionPyTemporalPropCmp(value.map(|v| v.into()))
    }
}

impl Repr for OptionPyTemporalProp {
    fn repr(&self) -> String {
        self.0.repr()
    }
}

impl<'py> IntoPyObject<'py> for OptionPyTemporalProp {
    type Target = <Option<PyTemporalProp> as IntoPyObject<'py>>::Target;
    type Output = <Option<PyTemporalProp> as IntoPyObject<'py>>::Output;
    type Error = <Option<PyTemporalProp> as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        self.0.into_pyobject(py)
    }
}

impl From<Option<DynTemporalProperty>> for OptionPyTemporalProp {
    fn from(value: Option<DynTemporalProperty>) -> Self {
        Self(value.map(|v| v.into()))
    }
}

py_iterable!(
    /// A lazy list of one temporal property, one entry per entity (None where the entity does not have it).
    PyTemporalPropList,
    Option<DynTemporalProperty>,
    OptionPyTemporalProp => "Optional[TemporalProperty]"
);

py_iterable_comp!(
    PyTemporalPropList,
    OptionPyTemporalPropCmp,
    PyTemporalPropListCmp
);

#[pymethods]
impl PyTemporalPropList {
    /// Update history (one history per underlying entity).
    ///
    /// Returns:
    ///     HistoryIterable: The update history of each entity.
    #[getter]
    pub fn history(&self) -> HistoryIterable {
        let builder = self.builder.clone();
        (move || {
            builder().map(|p| {
                p.map(|v| v.history().into_arc_dyn())
                    .unwrap_or(History::create_empty().into_arc_dyn())
            })
        })
        .into()
    }

    /// Per-entity list of property values across each entity's history.
    ///
    /// Returns:
    ///     PyPropHistValueList: The values of each entity.
    pub fn values(&self) -> PyPropHistValueList {
        let builder = self.builder.clone();
        (move || builder().map(|p| p.map(|v| v.values().collect_vec()).unwrap_or_default())).into()
    }

    /// Per-entity list of `(time, value)` pairs across each entity's history.
    ///
    /// Returns:
    ///     PyPropHistItemsList: The `(time, value)` pairs.
    pub fn items(&self) -> PyPropHistItemsList {
        let builder = self.builder.clone();
        (move || builder().map(|p| p.map(|v| v.iter().collect_vec()).unwrap_or_default())).into()
    }

    /// Value of each entity's property at the given time (latest update at or before `t`).
    ///
    /// Arguments:
    ///     t (TimeInput): the time at which to evaluate the property.
    ///
    /// Returns:
    ///     PyPropValueList: The value at that time for each entity.
    pub fn at(&self, t: EventTime) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || builder().map(move |p| p.and_then(|v| v.at(t)))).into()
    }

    /// Latest value of each entity's property.
    ///
    /// Returns:
    ///     PyPropValueList: The latest value for each entity.
    pub fn value(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || builder().map(|p| p.and_then(|v| v.latest()))).into()
    }
}

py_nested_iterable_base!(
    /// A lazy nested list of temporal property views, one inner list per outer element.
    PyTemporalPropsListList,
    DynTemporalProperties,
    PyTemporalProperties
);

#[derive(PartialEq)]
pub struct PyTemporalPropsListListCmp(HashMap<ArcStr, PyTemporalPropListListCmp>);

impl From<&PyTemporalPropsListList> for PyTemporalPropsListListCmp {
    fn from(value: &PyTemporalPropsListList) -> Self {
        Self(
            value
                .items()
                .into_iter()
                .map(|(k, v)| (k, v.into()))
                .collect(),
        )
    }
}

impl From<HashMap<ArcStr, PyTemporalPropListListCmp>> for PyTemporalPropsListListCmp {
    fn from(value: HashMap<ArcStr, PyTemporalPropListListCmp>) -> Self {
        Self(value)
    }
}

impl<'py> FromPyObject<'_, 'py> for PyTemporalPropsListListCmp {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(v) = ob.extract::<PyRef<PyTemporalPropsListList>>() {
            Ok(Self::from(v.deref()))
        } else if let Ok(v) = ob.extract::<HashMap<ArcStr, PyTemporalPropListListCmp>>() {
            Ok(Self::from(v))
        } else {
            Err(PyTypeError::new_err("cannot compare"))
        }
    }
}

py_eq!(PyTemporalPropsListList, PyTemporalPropsListListCmp);

#[pymethods]
impl PyTemporalPropsListList {
    /// Property keys present across the underlying entities.
    ///
    /// Returns:
    ///     list[str]: The keys.
    fn keys(&self) -> Vec<ArcStr> {
        self.iter()
            .flat_map(|it| it.map(|p| p.keys().collect_vec()))
            .next()
            .unwrap_or_default()
    }

    /// Per-key list of nested temporal property views.
    ///
    /// Returns:
    ///     list[PyTemporalPropListList]: The values, in key order.
    fn values(&self) -> Vec<PyTemporalPropListList> {
        self.keys()
            .into_iter()
            .map(|k| self.get(k).expect("key exists"))
            .collect()
    }

    /// Pairs of `(key, nested temporal property list)` for every property key.
    ///
    /// Returns:
    ///     list[tuple[str, PyTemporalPropListList]]: The `(key, value)` pairs.
    fn items(&self) -> Vec<(ArcStr, PyTemporalPropListList)> {
        self.keys().into_iter().zip(self.values()).collect()
    }

    /// Latest value of each property across the nested entities.
    ///
    /// Returns:
    ///     dict[str, PyPropValueListList]: The latest values, keyed by property name.
    fn latest(&self) -> HashMap<ArcStr, PyPropValueListList> {
        let builder = self.builder.clone();
        self.keys()
            .into_iter()
            .map(move |k| {
                let builder = builder.clone();
                let nk = k.clone();
                (
                    k,
                    (move || {
                        let nk = nk.clone();
                        builder().map(move |it| {
                            let nk = nk.clone();
                            it.map(move |p| p.get(nk.as_ref()).and_then(|v| v.latest()))
                        })
                    })
                    .into(),
                )
            })
            .collect()
    }

    /// Full update history of each property across the nested entities.
    ///
    /// Returns:
    ///     dict[str, PyPropHistItemsListList]: The update histories, keyed by property name.
    fn histories(&self) -> HashMap<ArcStr, PyPropHistItemsListList> {
        let builder = self.builder.clone();
        self.keys()
            .into_iter()
            .map(move |k| {
                let builder = builder.clone();
                let kk = k.clone();
                let v = (move || {
                    let kk = kk.clone();
                    builder().map(move |it| {
                        let kk = kk.clone();
                        it.map(move |p| {
                            p.get(kk.as_ref())
                                .map(|v| v.iter().collect::<Vec<_>>())
                                .unwrap_or_default()
                        })
                    })
                })
                .into();
                (k, v)
            })
            .collect()
    }

    fn __getitem__(&self, key: ArcStr) -> PyResult<PyTemporalPropListList> {
        self.get(key).ok_or(PyKeyError::new_err("unknown property"))
    }

    fn __contains__(&self, key: &str) -> bool {
        self.iter()
            .filter_map(|mut it| it.next())
            .next()
            .is_some_and(|p| p.contains(key))
    }

    fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    /// Look up a nested temporal property by key.
    ///
    /// Arguments:
    ///     key (str): property key.
    ///
    /// Returns:
    ///     Optional[PyTemporalPropListList]: The value for the key, or `None` if the key is missing.
    fn get(&self, key: ArcStr) -> Option<PyTemporalPropListList> {
        self.__contains__(&key).then(|| {
            let builder = self.builder.clone();
            let key = key.clone();
            (move || {
                let key = key.clone();
                builder().map(move |it| {
                    let key = key.clone();
                    it.map(move |p| p.get(&key))
                })
            })
            .into()
        })
    }
}

py_nested_iterable!(
    /// A lazy nested list of one temporal property, one inner list per outer element (None where the entity does not have it).
    PyTemporalPropListList,
    Option<DynTemporalProperty>,
    OptionPyTemporalProp => "Optional[TemporalProperty]"
);

py_iterable_comp!(
    PyTemporalPropListList,
    PyTemporalPropListCmp,
    PyTemporalPropListListCmp
);

#[pymethods]
impl PyTemporalPropListList {
    /// Update history (per outer entity, per inner entity).
    ///
    /// Returns:
    ///     NestedHistoryIterable: The update history of each entity.
    #[getter]
    pub fn history(&self) -> NestedHistoryIterable {
        let builder = self.builder.clone();
        (move || {
            builder().map(|it| {
                it.map(|p| {
                    p.map(|v| v.history().into_arc_dyn())
                        .unwrap_or(History::create_empty().into_arc_dyn())
                })
            })
        })
        .into()
    }

    /// Nested list of property values across each inner entity's history.
    ///
    /// Returns:
    ///     PyPropHistValueListList: The values of each entity.
    pub fn values(&self) -> PyPropHistValueListList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|it| it.map(|p| p.map(|v| v.values().collect_vec()).unwrap_or_default()))
        })
        .into()
    }

    /// Nested list of `(time, value)` pairs across each inner entity's history.
    ///
    /// Returns:
    ///     PyPropHistItemsListList: The `(time, value)` pairs.
    pub fn items(&self) -> PyPropHistItemsListList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|it| it.map(|p| p.map(|v| v.iter().collect_vec()).unwrap_or_default()))
        })
        .into()
    }

    /// Value of each inner entity's property at the given time.
    ///
    /// Arguments:
    ///     t (TimeInput): the time at which to evaluate the property.
    ///
    /// Returns:
    ///     PyPropValueListList: The value at that time for each entity.
    pub fn at(&self, t: EventTime) -> PyPropValueListList {
        let builder = self.builder.clone();
        (move || builder().map(move |it| it.map(move |p| p.and_then(|v| v.at(t))))).into()
    }

    /// Latest value of each inner entity's property.
    ///
    /// Returns:
    ///     PyPropValueListList: The latest value for each entity.
    pub fn value(&self) -> PyPropValueListList {
        let builder = self.builder.clone();
        (move || builder().map(|it| it.map(|p| p.and_then(|v| v.latest())))).into()
    }

    /// Flatten the nested temporal property list to a single list of temporal properties.
    ///
    /// Returns:
    ///     PyTemporalPropList: The flattened values.
    pub fn flatten(&self) -> PyTemporalPropList {
        let builder = self.builder.clone();
        (move || builder().flatten()).into()
    }
}

#[pymethods]
impl PyPropHistValueListList {
    /// Flatten the nested history-values list to a single history-values list.
    ///
    /// Returns:
    ///     PyPropHistValueList: The flattened values.
    pub fn flatten(&self) -> PyPropHistValueList {
        let builder = self.builder.clone();
        (move || builder().flatten()).into()
    }

    /// Number of property values in each row.
    ///
    /// Returns:
    ///     NestedUsizeIterable: The number of values per row.
    pub fn count(&self) -> NestedUsizeIterable {
        let builder = self.builder.clone();
        (move || builder().map(|it| it.map(|itit| itit.len()))).into()
    }

    /// Median of the property values in each row.
    ///
    /// Returns:
    ///     PyPropValueListList: The median per row, or None where a row is empty or has a non-numeric value.
    pub fn median(&self) -> PyPropValueListList {
        let builder = self.builder.clone();
        (move || builder().map(|it| it.map(compute_median))).into()
    }

    /// Maximum property value in each row.
    ///
    /// Returns:
    ///     PyPropValueListList: The maximum per row, or None where a row is empty or its values cannot be compared.
    pub fn max(&self) -> PyPropValueListList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|it| {
                it.map(|data| generalised_reduce(data, |a, b| a.max(b), |d| d.dtype().has_cmp()))
            })
        })
        .into()
    }

    /// Minimum property value in each row.
    ///
    /// Returns:
    ///     PyPropValueListList: The minimum per row, or None where a row is empty or its values cannot be compared.
    pub fn min(&self) -> PyPropValueListList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|it| {
                it.map(|data| generalised_reduce(data, |a, b| a.min(b), |d| d.dtype().has_cmp()))
            })
        })
        .into()
    }

    /// Sum of the property values in each row.
    ///
    /// Returns:
    ///     PyPropValueListList: The sum per row, or None where a row is empty or its values cannot be added.
    pub fn sum(&self) -> PyPropValueListList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|it| {
                it.map(|data| generalised_reduce(data, |a, b| a + b, |d| d.dtype().has_add()))
            })
        })
        .into()
    }

    /// Mean of the property values in each row.
    ///
    /// Returns:
    ///     PyPropValueListList: The mean per row, or None where a row is empty or has a non-numeric value.
    pub fn mean(&self) -> PyPropValueListList {
        let builder = self.builder.clone();
        (move || builder().map(|it| it.map(compute_mean))).into()
    }
}

#[pymethods]
impl PropIterable {
    /// Sum of the property values.
    ///
    /// Returns:
    ///     Optional[PropValue]: The sum, or None if empty or the values cannot be added.
    pub fn sum(&self) -> PropValue {
        generalised_reduce(self.iter(), |a, b| a + b, |d| d.dtype().has_add())
    }

    /// Median of the property values.
    ///
    /// Returns:
    ///     Optional[float]: The median, or None if empty or any value is not numeric.
    pub fn median(&self) -> PropValue {
        compute_median(self.iter().collect())
    }

    /// Number of property values.
    ///
    /// Returns:
    ///     int: The number of values.
    pub fn count(&self) -> usize {
        self.iter().count()
    }

    /// Minimum property value.
    ///
    /// Returns:
    ///     Optional[PropValue]: The minimum, or None if empty or the values cannot be compared.
    pub fn min(&self) -> PropValue {
        generalised_reduce(self.iter(), |a, b| a.min(b), |d| d.dtype().has_cmp())
    }

    /// Maximum property value.
    ///
    /// Returns:
    ///     Optional[PropValue]: The maximum, or None if empty or the values cannot be compared.
    pub fn max(&self) -> PropValue {
        generalised_reduce(self.iter(), |a, b| a.max(b), |d| d.dtype().has_cmp())
    }

    /// Mean of the property values. Alias for mean().
    ///
    /// Returns:
    ///     Optional[float]: The mean, or None if empty or any value is not numeric.
    pub fn average(&self) -> PropValue {
        self.mean()
    }

    /// Mean of the property values.
    ///
    /// Returns:
    ///     Optional[float]: The mean, or None if empty or any value is not numeric.
    pub fn mean(&self) -> PropValue {
        compute_mean(self.iter())
    }
}

#[pymethods]
impl PyPropHistValueList {
    /// Sum of the property values in each row.
    ///
    /// Returns:
    ///     PyPropValueList: The sum per row, or None where a row is empty or its values cannot be added.
    pub fn sum(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|data| generalised_reduce(data, |a, b| a + b, |d| d.dtype().has_add()))
        })
        .into()
    }

    /// Minimum property value in each row.
    ///
    /// Returns:
    ///     PyPropValueList: The minimum per row, or None where a row is empty or its values cannot be compared.
    pub fn min(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|data| generalised_reduce(data, |a, b| a.min(b), |d| d.dtype().has_cmp()))
        })
        .into()
    }

    /// Maximum property value in each row.
    ///
    /// Returns:
    ///     PyPropValueList: The maximum per row, or None where a row is empty or its values cannot be compared.
    pub fn max(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|data| generalised_reduce(data, |a, b| a.max(b), |d| d.dtype().has_cmp()))
        })
        .into()
    }

    /// Median of the property values in each row.
    ///
    /// Returns:
    ///     PyPropValueList: The median per row, or None where a row is empty or has a non-numeric value.
    pub fn median(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || builder().map(compute_median)).into()
    }

    /// Mean of the property values in each row. Alias for mean().
    ///
    /// Returns:
    ///     PyPropValueList: The mean per row, or None where a row is empty or has a non-numeric value.
    pub fn average(&self) -> PyPropValueList {
        self.mean()
    }

    /// Mean of the property values in each row.
    ///
    /// Returns:
    ///     PyPropValueList: The mean per row, or None where a row is empty or has a non-numeric value.
    pub fn mean(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || builder().map(compute_mean)).into()
    }

    /// Number of property values in each row.
    ///
    /// Returns:
    ///     UsizeIterable: The number of values per row.
    pub fn count(&self) -> UsizeIterable {
        let builder = self.builder.clone();
        (move || builder().map(|it| it.len())).into()
    }

    /// Flatten the per-row history values into a single iterable of values.
    ///
    /// Returns:
    ///     PropIterable: The flattened values.
    pub fn flatten(&self) -> PropIterable {
        let builder = self.builder.clone();
        (move || builder().flatten()).into()
    }
}

#[pymethods]
impl PyPropValueList {
    /// Sum of the property values, ignoring None.
    ///
    /// Returns:
    ///     Optional[PropValue]: The sum, or None if there are no values or they cannot be added.
    pub fn sum(&self) -> Option<Prop> {
        generalised_reduce(self.iter().flatten(), |a, b| a + b, |d| d.dtype().has_add())
    }

    /// Number of entries in the list, including None.
    ///
    /// Returns:
    ///     int: The number of entries.
    pub fn count(&self) -> usize {
        self.iter().count()
    }

    /// Minimum property value, ignoring None.
    ///
    /// Returns:
    ///     Optional[PropValue]: The minimum, or None if there are no values or they cannot be compared.
    pub fn min(&self) -> PropValue {
        generalised_reduce(
            self.iter().flatten(),
            |a, b| a.min(b),
            |d| d.dtype().has_cmp(),
        )
    }

    /// Maximum property value, ignoring None.
    ///
    /// Returns:
    ///     Optional[PropValue]: The maximum, or None if there are no values or they cannot be compared.
    pub fn max(&self) -> PropValue {
        generalised_reduce(
            self.iter().flatten(),
            |a, b| a.max(b),
            |d| d.dtype().has_cmp(),
        )
    }

    /// Drop the None entries.
    ///
    /// Returns:
    ///     PyPropValueList: The entries that are not None.
    pub fn drop_none(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || builder().flatten()).into()
    }

    /// Median of the property values, ignoring None.
    ///
    /// Returns:
    ///     Optional[float]: The median, or None if there are no values or any value is not numeric.
    pub fn median(&self) -> PropValue {
        compute_median(self.iter().flatten().collect())
    }

    /// Mean of the property values, ignoring None.
    ///
    /// Returns:
    ///     Optional[float]: The mean, or None if there are no values or any value is not numeric.
    pub fn mean(&self) -> PropValue {
        compute_mean(self.iter().flatten())
    }

    /// Mean of the property values, ignoring None. Alias for mean().
    ///
    /// Returns:
    ///     Optional[float]: The mean, or None if there are no values or any value is not numeric.
    pub fn average(&self) -> PropValue {
        self.mean()
    }

    /// Collect the property values into an arrow-backed node state with a single column.
    ///
    /// The values are taken in order and aligned with the nodes of `graph`, so this is only
    /// meaningful when the list was produced by iterating over the nodes of the same graph.
    ///
    /// Arguments:
    ///     graph (GraphView): the graph whose nodes the values are aligned with
    ///     col_name (str): the name to give the column holding the property values
    ///
    /// Returns:
    ///     OutputNodeState: the values as a node state with one column named `col_name`
    pub fn arrow_compute(&self, graph: DynamicGraph, col_name: String) -> PyOutputNodeState {
        PyOutputNodeState::new(GenericNodeState::new_from_eval_mapped(
            graph.clone(),
            self.collect(),
            move |v| {
                IndexMap::<String, Option<PropUntagged>>::from([(
                    col_name.clone(),
                    v.map(Into::<PropUntagged>::into),
                )])
            },
            None,
        ))
    }
}

#[pymethods]
impl PyPropValueListList {
    /// Sum of the property values in each row, ignoring None.
    ///
    /// Returns:
    ///     PyPropValueList: The sum per row, or None where a row has no values or they cannot be added.
    pub fn sum(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || {
            builder()
                .map(|it| generalised_reduce(it.flatten(), |a, b| a + b, |d| d.dtype().has_add()))
        })
        .into()
    }

    /// Minimum property value in each row, ignoring None.
    ///
    /// Returns:
    ///     PyPropValueList: The minimum per row, or None where a row has no values or they cannot be compared.
    pub fn min(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|it| {
                generalised_reduce(it.flatten(), |a, b| a.min(b), |d| d.dtype().has_cmp())
            })
        })
        .into()
    }

    /// Maximum property value in each row, ignoring None.
    ///
    /// Returns:
    ///     PyPropValueList: The maximum per row, or None where a row has no values or they cannot be compared.
    pub fn max(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || {
            builder().map(|it| {
                generalised_reduce(it.flatten(), |a, b| a.max(b), |d| d.dtype().has_cmp())
            })
        })
        .into()
    }

    /// Mean of the property values in each row, ignoring None. Alias for mean().
    ///
    /// Returns:
    ///     PyPropValueList: The mean per row, or None where a row has no values or has a non-numeric value.
    pub fn average(&self) -> PyPropValueList {
        self.mean()
    }

    /// Mean of the property values in each row, ignoring None.
    ///
    /// Returns:
    ///     PyPropValueList: The mean per row, or None where a row has no values or has a non-numeric value.
    pub fn mean(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || builder().map(|it| compute_mean(it.flatten()))).into()
    }

    /// Median of the property values in each row, ignoring None.
    ///
    /// Returns:
    ///     PyPropValueList: The median per row, or None where a row has no values or has a non-numeric value.
    pub fn median(&self) -> PyPropValueList {
        let builder = self.builder.clone();

        (move || builder().map(|it| compute_median(it.flatten().collect()))).into()
    }

    /// Flatten the nested iterable into a single list of values.
    ///
    /// Returns:
    ///     PyPropValueList: The flattened values.
    pub fn flatten(&self) -> PyPropValueList {
        let builder = self.builder.clone();
        (move || builder().flatten()).into()
    }

    /// Number of entries in each row, including None.
    ///
    /// Returns:
    ///     UsizeIterable: The number of entries per row.
    pub fn count(&self) -> UsizeIterable {
        let builder = self.builder.clone();
        (move || builder().map(|it| it.count())).into()
    }

    /// Drop missing entries from each row.
    ///
    /// Returns:
    ///     PyPropValueListList: The rows without their `None` entries.
    pub fn drop_none(&self) -> PyPropValueListList {
        let builder = self.builder.clone();
        (move || builder().map(|it| it.filter(|x| x.is_some()))).into()
    }
}

py_iterable!(
    /// A lazy list of property histories, one list of values per entity.
    PyPropHistValueList, Vec<Prop> => "list[PropValue]"
);
py_iterable_comp!(PyPropHistValueList, Vec<Prop>, PyPropHistValueListCmp);
py_nested_iterable!(
    /// A lazy nested list of property histories, one inner list per outer element.
    PyPropHistValueListList, Vec<Prop> => "list[PropValue]"
);
py_iterable_comp!(
    PyPropHistValueListList,
    PyPropHistValueListCmp,
    PropHistValueListListCmp
);

py_iterable!(
    /// A lazy list of property histories, one list of (time, value) pairs per entity.
    PyPropHistItemsList, PropHistItems => "list[Tuple[EventTime, PropValue]]"
);
py_iterable_comp!(PyPropHistItemsList, PropHistItems, PyPropHistItemsListCmp);
py_nested_iterable!(
    /// A lazy nested list of property histories as (time, value) pairs, one inner list per outer element.
    PyPropHistItemsListList, PropHistItems => "list[Tuple[EventTime, PropValue]]"
);
py_iterable_comp!(
    PyPropHistItemsListList,
    PyPropHistItemsListCmp,
    PyPropHistItemsListListCmp
);

fn compute_median(data: Vec<Prop>) -> Option<Prop> {
    Prop::median(data)
}

fn compute_mean(data: impl IntoIterator<Item = Prop>) -> Option<Prop> {
    Prop::mean(data)
}
