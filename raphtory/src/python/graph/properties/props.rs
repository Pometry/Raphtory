use crate::{
    db::api::{
        properties::{
            dyn_props::{DynMetadata, DynProperties, DynTemporalProperties},
            internal::InternalPropertiesOps,
            Properties,
        },
        state::NodeStateOps,
        view::{
            internal::{DynamicGraph, Static},
            NodeViewOps,
        },
    },
    prelude::{EdgeViewOps, PropertiesOps},
    python::{
        graph::properties::{
            CollectionOf, MetadataListList, MetadataView, PyMetadata, PyTemporalPropsList,
            PyTemporalPropsListList,
        },
        types::{
            iterable::Iterable,
            repr::{iterator_dict_repr, Repr},
            wrappers::prop::PropValue,
        },
        utils::{table_stream, PyGenericIterator},
    },
};
use pyo3::{
    exceptions::{PyKeyError, PyTypeError},
    prelude::*,
    types::PyCapsule,
};
use raphtory_api::core::{
    entities::properties::prop::{Prop, PropType},
    storage::arc_str::ArcStr,
};
use std::{collections::HashMap, ops::Deref, sync::Arc};

#[derive(Clone, Debug)]
pub struct PyPropsComp(HashMap<ArcStr, Prop>);

impl PartialEq for PyPropsComp {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl<'py> FromPyObject<'_, 'py> for PyPropsComp {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(sp) = ob.extract::<PyRef<PyMetadata>>() {
            Ok(sp.deref().into())
        } else if let Ok(p) = ob.extract::<PyRef<PyProperties>>() {
            Ok(p.deref().into())
        } else if let Ok(m) = ob.extract::<HashMap<ArcStr, Prop>>() {
            Ok(PyPropsComp(m))
        } else {
            Err(PyTypeError::new_err("not comparable with properties"))
        }
    }
}

impl From<&PyMetadata> for PyPropsComp {
    fn from(value: &PyMetadata) -> Self {
        Self(value.as_dict())
    }
}

impl From<&PyProperties> for PyPropsComp {
    fn from(value: &PyProperties) -> Self {
        Self(value.as_dict())
    }
}

impl From<DynMetadata> for PyPropsComp {
    fn from(value: DynMetadata) -> Self {
        Self(value.as_map())
    }
}

impl From<DynProperties> for PyPropsComp {
    fn from(value: DynProperties) -> Self {
        Self(value.as_map())
    }
}

/// A view of the properties of an entity
#[pyclass(name = "Properties", module = "raphtory", frozen)]
pub struct PyProperties {
    props: DynProperties,
}

py_eq!(PyProperties, PyPropsComp);

#[pymethods]
impl PyProperties {
    /// Get the latest value of a property.
    ///
    /// Metadata is not searched; use `metadata` for it.
    ///
    /// Arguments:
    ///     key (str): the name of the property.
    ///
    /// Returns:
    ///     Optional[PropValue]: the latest value, or None if the property has no value.
    pub fn get(&self, key: &str) -> Option<Prop> {
        self.props.get(key)
    }

    /// Get the PropType of a property. Specifically, returns the PropType of the latest value for this property if it exists.
    ///
    /// Arguments:
    ///     key (str): the name of the property.
    ///
    /// Returns:
    ///     PropType: The type of the property's latest value.
    pub fn get_dtype_of(&self, key: &str) -> Option<PropType> {
        self.props.get(key).map(|p| p.dtype())
    }

    /// Check if property `key` exists.
    ///
    /// Returns:
    ///     bool:
    pub fn __contains__(&self, key: &str) -> bool {
        self.props.get(key).is_some()
    }

    /// Gets property value if it exists, otherwise raises `KeyError`
    ///
    /// Returns:
    ///     dict[PropValue]:
    fn __getitem__(&self, key: &str) -> PyResult<Prop> {
        self.props
            .get(key)
            .ok_or(PyKeyError::new_err("No such property"))
    }

    /// Iterate over property keys
    ///
    /// Returns:
    ///     Iterator[str]:
    fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    /// Number of properties
    ///
    /// Returns:
    ///     int:
    fn __len__(&self) -> usize {
        self.keys().len()
    }

    /// Get the names for all properties
    ///
    /// Returns:
    ///     list[str]: The keys.
    pub fn keys(&self) -> Vec<ArcStr> {
        self.props.iter_filtered().map(|(key, _)| key).collect()
    }

    /// Get the values of the properties.
    ///
    /// Arguments:
    ///     keys (list[str], optional): restrict the result to these names, in
    ///         the given order. Defaults to every key, in `keys()` order.
    ///
    /// Returns:
    ///     list[PropValue]: The values, in key order.
    #[pyo3(signature = (keys = None))]
    pub fn values(&self, keys: Option<Vec<String>>) -> Vec<Prop> {
        match keys {
            Some(keys) => keys
                .iter()
                .filter_map(|k| self.props.get(k.as_str()))
                .collect(),
            None => self.props.iter_filtered().map(|(_, value)| value).collect(),
        }
    }

    /// Get a list of key-value pairs
    ///
    /// Returns:
    ///     list[Tuple[str, PropValue]]: The `(key, value)` pairs.
    pub fn items(&self) -> Vec<(ArcStr, Prop)> {
        self.props.as_vec()
    }

    /// Get a view of the temporal properties only.
    ///
    /// Returns:
    ///    TemporalProperties: The temporal properties.
    #[getter]
    pub fn temporal(&self) -> DynTemporalProperties {
        self.props.temporal()
    }

    /// Convert properties view to a dict.
    ///
    /// Returns:
    ///     dict[str, PropValue]: The entries as a dict, keyed by name.
    pub fn as_dict(&self) -> HashMap<ArcStr, Prop> {
        self.props.as_map()
    }

    pub fn __repr__(&self) -> String {
        format!(
            "Properties({{{}}})",
            iterator_dict_repr(self.items().into_iter())
        )
    }
}

impl<P: Into<DynProperties>> From<P> for PyProperties {
    fn from(value: P) -> Self {
        Self {
            props: value.into(),
        }
    }
}

impl<'py, P: InternalPropertiesOps + Clone + Send + Sync + 'static + Static> IntoPyObject<'py>
    for Properties<P>
{
    type Target = PyProperties;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyProperties::from(self).into_pyobject(py)
    }
}

impl<'py> IntoPyObject<'py> for Properties<DynamicGraph> {
    type Target = PyProperties;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyProperties::from(self).into_pyobject(py)
    }
}

impl<'py> IntoPyObject<'py> for DynProperties {
    type Target = PyProperties;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyProperties::from(self).into_pyobject(py)
    }
}

impl<P: InternalPropertiesOps + Clone> Repr for Properties<P> {
    fn repr(&self) -> String {
        format!("Properties({{{}}})", iterator_dict_repr(self.iter()))
    }
}

impl Repr for PyProperties {
    fn repr(&self) -> String {
        self.props.repr()
    }
}

#[derive(PartialEq, Clone)]
pub struct PyPropsListCmp(HashMap<ArcStr, PyPropValueListCmp>);

impl<'py> FromPyObject<'_, 'py> for PyPropsListCmp {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(sp) = ob.extract::<PyRef<MetadataView>>() {
            Ok(sp.deref().into())
        } else if let Ok(p) = ob.extract::<PyRef<PropertiesView>>() {
            Ok(p.deref().into())
        } else if let Ok(m) = ob.extract::<HashMap<ArcStr, PyPropValueListCmp>>() {
            Ok(Self(m))
        } else {
            Err(PyTypeError::new_err("not comparable with properties"))
        }
    }
}

impl From<&MetadataView> for PyPropsListCmp {
    fn from(value: &MetadataView) -> Self {
        Self(
            value
                .items()
                .into_iter()
                .map(|(k, v)| (k, v.into()))
                .collect(),
        )
    }
}

impl From<&PropertiesView> for PyPropsListCmp {
    fn from(value: &PropertiesView) -> Self {
        Self(
            value
                .items()
                .into_iter()
                .map(|(k, v)| (k, v.into()))
                .collect(),
        )
    }
}

/// The properties of a collection of nodes or edges.
///
/// It can also be read as a table of updates through the Arrow PyCapsule interface, for example
/// with `pyarrow.table(g.nodes.properties)`, and loaded into a graph with `load_nodes` or
/// `load_edges`.
#[pyclass(frozen, module = "raphtory")]
pub struct PropertiesView {
    properties: Iterable<DynProperties, PyProperties>,
    collection: CollectionOf,
}

impl PropertiesView {
    pub(crate) fn new(collection: CollectionOf) -> Self {
        let name = "PropertiesView";
        let properties = match collection.clone() {
            CollectionOf::Nodes(nodes) => {
                Iterable::new(name, move || nodes.properties().into_iter_values())
            }
            CollectionOf::Path(path) => Iterable::new(name, move || path.properties()),
            CollectionOf::Edges(edges) => Iterable::new(name, move || edges.properties()),
        };
        Self {
            properties,
            collection,
        }
    }
}

impl Deref for PropertiesView {
    type Target = Iterable<DynProperties, PyProperties>;

    fn deref(&self) -> &Self::Target {
        &self.properties
    }
}

impl Repr for PropertiesView {
    fn repr(&self) -> String {
        self.properties.repr()
    }
}

py_eq!(PropertiesView, PyPropsListCmp);

#[pymethods]
impl PropertiesView {
    /// Get property value.
    ///
    /// Arguments:
    ///     key (str): the name of the property.
    ///
    /// Returns:
    ///     PyPropValueList: The values for the key.
    pub fn get(&self, key: &str) -> Option<PyPropValueList> {
        self.__contains__(key).then(|| {
            let builder = self.builder.clone();
            let key = Arc::new(key.to_owned());
            (move || {
                let key = key.clone();
                builder().map(move |p| p.get(key.as_ref()))
            })
            .into()
        })
    }

    pub fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    /// Check if property `key` exists.
    pub fn __contains__(&self, key: &str) -> bool {
        self.iter().next().is_some_and(|p| p.contains(key))
    }

    fn __getitem__(&self, key: &str) -> PyResult<PyPropValueList> {
        self.get(key).ok_or(PyKeyError::new_err("No such property"))
    }

    /// Get the names for all properties.
    ///
    /// Returns:
    ///     list[str]: The keys.
    pub fn keys(&self) -> Vec<ArcStr> {
        self.iter()
            .next()
            .map(|p| p.keys().collect())
            .unwrap_or_default()
    }

    /// Get the values of the properties.
    ///
    /// Returns:
    ///     PyPropValueListList: The values, in key order.
    pub fn values(&self) -> PyPropValueListList {
        let builder = self.builder.clone();
        let keys = Arc::new(self.keys());
        (move || {
            let builder = builder.clone();
            let keys = keys.clone();
            (0..keys.len()).map(move |index| {
                let builder = builder.clone();
                let keys = keys.clone();
                builder().map(move |p| {
                    let key = &keys[index];
                    p.get(key)
                })
            })
        })
        .into()
    }

    /// Get a list of key-value pairs.
    ///
    /// Returns:
    ///     list[Tuple[str, List[PropValue]]]: The `(key, value)` pairs.
    pub fn items(&self) -> Vec<(ArcStr, PyPropValueList)> {
        self.keys()
            .into_iter()
            .flat_map(|k| self.get(&k).map(|v| (k, v)))
            .collect()
    }

    /// Get a view of the temporal properties only.
    ///
    /// Returns:
    ///     PyTemporalPropsList: The temporal properties.
    #[getter]
    pub fn temporal(&self) -> PyTemporalPropsList {
        PyTemporalPropsList::new(self.collection.clone())
    }

    /// Convert properties view to a dict.
    ///
    /// Returns:
    ///     dict[str, List[PropValue]]: The entries as a dict, keyed by name.
    pub fn as_dict(&self) -> HashMap<ArcStr, Vec<Option<Prop>>> {
        self.items()
            .into_iter()
            .map(|(k, v)| (k, v.collect()))
            .collect()
    }

    pub fn __repr__(&self) -> String {
        format!(
            "Properties({{{}}})",
            iterator_dict_repr(self.items().into_iter())
        )
    }

    /// Export the updates that hold the latest value of a property as an Arrow table through the
    /// Arrow PyCapsule interface, each with just those properties.
    ///
    /// The columns are those of the updates table of `Nodes.to_arrow()` or `Edges.to_arrow()`,
    /// with "rap_time" in milliseconds since the epoch.
    ///
    /// Arguments:
    ///     requested_schema (object | None): A PyCapsule holding a C ArrowSchema to cast the table to, if the columns can be cast to it.
    ///
    /// Returns:
    ///     object: A PyCapsule holding a C ArrowArrayStream.
    #[pyo3(signature = (requested_schema = None))]
    pub fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyCapsule>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let table = py.detach(|| self.collection.updates_arrow_table(true))?;
        table_stream(py, table, requested_schema)
    }
}

py_nested_iterable_base!(
    /// The properties of a nested collection of nodes or edges, one inner list per outer element.
    PyNestedPropsIterable,
    DynProperties,
    PyProperties
);
py_eq!(PyNestedPropsIterable, PyMetadataListListCmp);

#[derive(PartialEq, Clone)]
pub struct PyMetadataListListCmp(HashMap<ArcStr, PyPropValueListListCmp>);

impl<'py> FromPyObject<'_, 'py> for PyMetadataListListCmp {
    type Error = PyErr;
    fn extract(ob: Borrowed<'_, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(sp) = ob.extract::<PyRef<MetadataListList>>() {
            Ok(sp.deref().into())
        } else if let Ok(p) = ob.extract::<PyRef<PyNestedPropsIterable>>() {
            Ok(p.deref().into())
        } else if let Ok(m) = ob.extract::<HashMap<ArcStr, PyPropValueListListCmp>>() {
            Ok(Self(m))
        } else {
            Err(PyTypeError::new_err("not comparable with properties"))
        }
    }
}

impl From<&MetadataListList> for PyMetadataListListCmp {
    fn from(value: &MetadataListList) -> Self {
        Self(
            value
                .items()
                .into_iter()
                .map(|(k, v)| (k, v.into()))
                .collect(),
        )
    }
}

impl From<&PyNestedPropsIterable> for PyMetadataListListCmp {
    fn from(value: &PyNestedPropsIterable) -> Self {
        Self(
            value
                .items()
                .into_iter()
                .map(|(k, v)| (k, v.into()))
                .collect(),
        )
    }
}

#[pymethods]
impl PyNestedPropsIterable {
    /// Get property value.
    ///
    /// Arguments:
    ///     key (str): the name of the property.
    ///
    /// Returns:
    ///     Optional[PyPropValueListList]: The value for the key, or `None` if the key is missing.
    pub fn get(&self, key: &str) -> Option<PyPropValueListList> {
        self.__contains__(key).then(|| {
            let builder = self.builder.clone();
            let key = Arc::new(key.to_owned());
            (move || {
                let key = key.clone();
                builder().map(move |it| {
                    let key = key.clone();
                    it.map(move |p| p.get(key.clone().as_ref()))
                })
            })
            .into()
        })
    }

    /// Check if property `key` exists.
    pub fn __contains__(&self, key: &str) -> bool {
        self.iter()
            .filter_map(|mut it| it.next())
            .next()
            .is_some_and(|p| p.contains(key))
    }

    fn __getitem__(&self, key: &str) -> Result<PyPropValueListList, PyErr> {
        self.get(key).ok_or(PyKeyError::new_err("No such property"))
    }

    /// Get the names for all properties.
    ///
    /// Returns:
    ///     list[str]: The keys.
    pub fn keys(&self) -> Vec<ArcStr> {
        self.iter()
            .filter_map(|mut it| it.next())
            .next()
            .map(|p| p.keys().collect())
            .unwrap_or_default()
    }

    pub fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    /// Get the values of the properties.
    ///
    /// Returns:
    ///     list[PyPropValueListList]: one nested list of values per property key.
    pub fn values(&self) -> Vec<PyPropValueListList> {
        self.keys()
            .into_iter()
            .flat_map(|key| self.get(&key))
            .collect()
    }

    /// Get a list of key-value pairs.
    ///
    /// Returns:
    ///     list[Tuple[str, PyPropValueListList]]: The `(key, value)` pairs.
    pub fn items(&self) -> Vec<(ArcStr, PyPropValueListList)> {
        self.keys().into_iter().zip(self.values()).collect()
    }

    /// Get a view of the temporal properties only.
    ///
    /// Returns:
    ///     PyTemporalPropsListList: The temporal properties.
    #[getter]
    pub fn temporal(&self) -> PyTemporalPropsListList {
        let builder = self.builder.clone();
        (move || builder().map(|it| it.map(|p| p.temporal()))).into()
    }

    /// Convert properties view to a dict.
    ///
    /// Returns:
    ///     dict[str, List[List[PropValue]]]: The entries as a dict, keyed by name.
    pub fn as_dict(&self) -> HashMap<ArcStr, Vec<Vec<Option<Prop>>>> {
        self.items()
            .into_iter()
            .map(|(k, v)| (k, v.collect()))
            .collect()
    }
}

py_iterable!(
    /// A lazy list of property values, one per entity (None where the entity does not have the property).
    PyPropValueList,
    PropValue,
    PropValue => "Optional[PropValue]"
);
py_iterable_comp!(PyPropValueList, PropValue, PyPropValueListCmp);

py_nested_iterable!(
    /// A lazy nested list of property values, one inner list per outer element (None where the entity does not have the property).
    PyPropValueListList,
    PropValue,
    PropValue => "Optional[PropValue]"
);
py_iterable_comp!(
    PyPropValueListList,
    PyPropValueListCmp,
    PyPropValueListListCmp
);
