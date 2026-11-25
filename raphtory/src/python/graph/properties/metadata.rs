use crate::{
    db::{
        api::{
            properties::{dyn_props::DynMetadata, internal::InternalPropertiesOps, Metadata},
            state::{ops::DynNodeFilter, NodeStateOps},
            view::{internal::DynamicGraph, NodeViewOps},
        },
        graph::{
            edges::{DynEdgeItem, Edges},
            nodes::Nodes,
            path::PathFromNode,
        },
    },
    errors::GraphError,
    export::{edge_metadata, node_metadata, path_node_metadata, ExportTable},
    prelude::{EdgeViewOps, PropertiesOps},
    python::{
        graph::properties::{
            props::PyPropsComp, PyMetadataListListCmp, PyPropValueList, PyPropValueListList,
            PyPropsListCmp,
        },
        types::{
            iterable::Iterable,
            repr::{iterator_dict_repr, Repr},
        },
        utils::{table_stream, PyGenericIterator},
    },
};
use pyo3::{
    exceptions::{PyKeyError, PyTypeError},
    prelude::*,
    types::PyCapsule,
};
use raphtory_api::core::{entities::properties::prop::Prop, storage::arc_str::ArcStr};
use std::{collections::HashMap, ops::Deref, sync::Arc};

impl<'py, P: InternalPropertiesOps + Send + Sync + 'static> IntoPyObject<'py>
    for Metadata<'static, P>
{
    type Target = PyMetadata;
    type Output = Bound<'py, Self::Target>;
    type Error = <Self::Target as IntoPyObject<'py>>::Error;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        PyMetadata::from(self).into_pyobject(py)
    }
}

impl<'a, P: InternalPropertiesOps> Repr for Metadata<'a, P> {
    fn repr(&self) -> String {
        format!("Metadata({{{}}})", iterator_dict_repr(self.iter_filtered()))
    }
}

/// A view of metadata of an entity
#[pyclass(name = "Metadata", module = "raphtory", frozen)]
pub struct PyMetadata {
    props: DynMetadata,
}

py_eq!(PyMetadata, PyPropsComp);

#[pymethods]
impl PyMetadata {
    /// lists the available property keys
    ///
    /// Returns:
    ///     list[str]: the property keys
    pub fn keys(&self) -> Vec<ArcStr> {
        self.props.iter_filtered().map(|(key, _)| key).collect()
    }

    /// lists the metadata values
    ///
    /// Arguments:
    ///     keys (list[str], optional): restrict the result to these names, in
    ///         the given order. Defaults to every key, in `keys()` order.
    ///
    /// Returns:
    ///     list[PropValue]:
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

    /// lists the property keys together with the corresponding value
    ///
    /// Returns:
    ///     list[Tuple[str, PropValue]]: the property keys with corresponding values
    pub fn items(&self) -> Vec<(ArcStr, Prop)> {
        self.props.as_vec()
    }

    /// get property value by key.
    ///
    /// Returns:
    ///     PropValue:
    ///
    /// Raises:
    ///     KeyError: if property `key` does not exist
    pub fn __getitem__(&self, key: &str) -> PyResult<Prop> {
        self.props
            .get(key)
            .ok_or(PyKeyError::new_err("No such property"))
    }

    /// get property value by key
    ///
    /// Arguments:
    ///     key (str): the name of the property
    ///
    /// Returns:
    ///     PropValue: the property value or `None` if value for `key` does not exist
    pub fn get(&self, key: &str) -> Option<Prop> {
        // Fixme: Add option to specify default?
        self.props.get(key)
    }

    /// as_dict() -> dict[str, Any]
    ///
    /// Convert the properties view to a python dict
    ///
    /// Returns:
    ///     dict[str, PropValue]:
    pub fn as_dict(&self) -> HashMap<ArcStr, Prop> {
        self.props.as_map()
    }

    /// Iterate over property keys
    ///
    /// Returns:
    ///     Iterator[str]: keys iterator
    pub fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    /// __contains__(key: str) -> bool
    ///
    /// Check if property `key` exists
    ///
    /// Returns:
    ///     bool:
    pub fn __contains__(&self, key: &str) -> bool {
        self.props.get(key).is_some()
    }

    /// __len__() -> int
    ///
    /// The number of properties
    ///
    /// Returns:
    ///     int:
    pub fn __len__(&self) -> usize {
        self.keys().len()
    }

    pub fn __repr__(&self) -> String {
        self.repr()
    }
}

impl<P: InternalPropertiesOps + Send + Sync + 'static> From<Metadata<'static, P>> for PyMetadata {
    fn from(value: Metadata<P>) -> Self {
        PyMetadata {
            props: Metadata::new(Arc::new(value.props)),
        }
    }
}

impl Repr for PyMetadata {
    fn repr(&self) -> String {
        self.props.repr()
    }
}

/// A collection of nodes or edges whose metadata we access.
#[derive(Clone)]
pub(crate) enum EntityCollection {
    Nodes(Nodes<'static, DynamicGraph, DynamicGraph, DynNodeFilter>),
    Path(PathFromNode<'static, DynamicGraph>),
    Edges(Edges<'static, DynamicGraph, DynEdgeItem>),
}

impl EntityCollection {
    /// The metadata table of the collection.
    fn metadata_table(&self) -> Result<ExportTable, GraphError> {
        match self {
            EntityCollection::Nodes(nodes) => node_metadata(nodes),
            EntityCollection::Path(path) => path_node_metadata(path),
            EntityCollection::Edges(edges) => edge_metadata(edges),
        }
    }
}

/// The metadata of a collection of nodes or edges.
///
/// It can also be read as a table through the Arrow PyCapsule interface, for example with
/// `pyarrow.table(g.nodes.metadata)`, and loaded into a graph with `load_node_metadata` or
/// `load_edge_metadata`.
#[pyclass(frozen, module = "raphtory")]
pub struct MetadataView {
    metadata: Iterable<DynMetadata, PyMetadata>,
    collection: EntityCollection,
}

impl MetadataView {
    pub(crate) fn new(collection: EntityCollection) -> Self {
        let name = "MetadataView";
        let metadata = match collection.clone() {
            EntityCollection::Nodes(nodes) => {
                Iterable::new(name, move || nodes.metadata().into_iter_values())
            }
            EntityCollection::Path(path) => Iterable::new(name, move || path.metadata()),
            EntityCollection::Edges(edges) => Iterable::new(name, move || edges.metadata()),
        };
        Self {
            metadata,
            collection,
        }
    }
}

impl Deref for MetadataView {
    type Target = Iterable<DynMetadata, PyMetadata>;

    fn deref(&self) -> &Self::Target {
        &self.metadata
    }
}

impl Repr for MetadataView {
    fn repr(&self) -> String {
        self.metadata.repr()
    }
}

py_eq!(MetadataView, PyPropsListCmp);

#[pymethods]
impl MetadataView {
    /// Metadata keys present across the underlying entities.
    ///
    /// Returns:
    ///     list[str]:
    pub fn keys(&self) -> Vec<ArcStr> {
        self.iter()
            .next()
            .map(|p| p.keys().collect())
            .unwrap_or_default()
    }

    /// Metadata values aligned with `keys()`.
    ///
    /// Returns:
    ///     list[PyPropValueList]:
    pub fn values(&self) -> Vec<PyPropValueList> {
        self.keys()
            .into_iter()
            .map(|k| self.get(k).expect("key exists"))
            .collect()
    }

    /// Pairs of `(key, value list)` for every metadata key.
    ///
    /// Returns:
    ///     list[tuple[str, PyPropValueList]]:
    pub fn items(&self) -> Vec<(ArcStr, PyPropValueList)> {
        self.keys().into_iter().zip(self.values()).collect()
    }

    pub fn __getitem__(&self, key: ArcStr) -> PyResult<PyPropValueList> {
        self.get(key).ok_or(PyKeyError::new_err("No such property"))
    }

    /// Look up a metadata value by key.
    ///
    /// Arguments:
    ///     key (str): metadata key.
    ///
    /// Returns:
    ///     Optional[PyPropValueList]:
    pub fn get(&self, key: ArcStr) -> Option<PyPropValueList> {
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

    pub fn __contains__(&self, key: &str) -> bool {
        self.iter().next().is_some_and(|p| p.contains(key))
    }

    pub fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    /// Materialise the metadata as a plain dict mapping each key to the
    /// list of values seen across the underlying entities.
    ///
    /// Returns:
    ///     dict[str, list]:
    pub fn as_dict(&self) -> HashMap<ArcStr, Vec<Option<Prop>>> {
        self.items()
            .into_iter()
            .map(|(k, v)| (k, v.collect()))
            .collect()
    }

    /// Export the metadata as an Arrow table through the Arrow PyCapsule interface.
    ///
    /// The metadata of nodes has one row per node, with the columns "rap_node_gid" and
    /// "rap_node_type". The metadata of edges has one row per layer of each edge, with the columns
    /// "rap_src_gid", "rap_dst_gid" and "rap_layer". These are followed by one column per metadata
    /// key. A cell is empty when the node or edge has no value for that key.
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
        let table = py.detach(|| self.collection.metadata_table())?;
        table_stream(py, table, requested_schema)
    }
}

py_nested_iterable_base!(MetadataListList, DynMetadata, PyMetadata);
py_eq!(MetadataListList, PyMetadataListListCmp);

#[pymethods]
impl MetadataListList {
    /// Metadata keys present across the underlying entities.
    ///
    /// Returns:
    ///     list[str]:
    pub fn keys(&self) -> Vec<ArcStr> {
        self.iter()
            .flat_map(|mut it| it.next().map(|p| p.keys().collect()))
            .next()
            .unwrap_or_default()
    }

    /// Per-key list of value lists.
    ///
    /// Returns:
    ///     list[PyPropValueListList]:
    pub fn values(&self) -> Vec<PyPropValueListList> {
        self.keys()
            .into_iter()
            .map(|k| self.get(k).expect("key exists"))
            .collect()
    }

    /// Pairs of `(key, value list-of-lists)` for every metadata key.
    ///
    /// Returns:
    ///     list[tuple[str, PyPropValueListList]]:
    pub fn items(&self) -> Vec<(ArcStr, PyPropValueListList)> {
        self.keys().into_iter().zip(self.values()).collect()
    }

    pub fn __getitem__(&self, key: ArcStr) -> PyResult<PyPropValueListList> {
        self.get(key).ok_or(PyKeyError::new_err("No such property"))
    }

    pub fn __iter__(&self) -> PyGenericIterator {
        self.keys().into_iter().into()
    }

    /// Look up the metadata for `key` across all entities.
    ///
    /// Arguments:
    ///     key (str): metadata key.
    ///
    /// Returns:
    ///     Optional[PyPropValueListList]:
    pub fn get(&self, key: ArcStr) -> Option<PyPropValueListList> {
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

    pub fn __contains__(&self, key: &str) -> bool {
        self.iter()
            .filter_map(|mut it| it.next())
            .next()
            .is_some_and(|p| p.contains(key))
    }

    /// Materialise as a dict mapping each key to a list of value lists.
    ///
    /// Returns:
    ///     dict[str, list]:
    pub fn as_dict(&self) -> HashMap<ArcStr, Vec<Vec<Option<Prop>>>> {
        self.items()
            .into_iter()
            .map(|(k, v)| (k, v.collect()))
            .collect()
    }
}
