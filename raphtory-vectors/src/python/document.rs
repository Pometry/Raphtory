use std::sync::Arc;

use crate::{Document, DocumentEntity, Embedding};
use pyo3::{prelude::*, IntoPyObjectExt};
use pyo3_arrow::PyArray;
use raphtory::{
    db::api::view::DynamicGraph,
    python::types::repr::{Repr, StructReprBuilder},
};

/// A document corresponding to a graph entity. Used to generate embeddings.
#[pyclass(name = "Document", module = "raphtory.vectors", frozen, from_py_object)]
#[derive(Clone)]
pub struct PyDocument(pub(crate) Document<DynamicGraph>);

impl From<PyDocument> for Document<DynamicGraph> {
    fn from(value: PyDocument) -> Self {
        value.0
    }
}

#[pymethods]
impl PyDocument {
    /// The document content.
    ///
    /// Returns:
    ///     str: Content of the document.
    #[getter]
    fn content(&self) -> &str {
        &self.0.content
    }

    /// The graph entity corresponding to the document.
    ///
    /// Returns:
    ///     Optional[Any]: The node or edge the document was made from.
    #[getter]
    fn entity(&self, py: Python) -> PyResult<Py<PyAny>> {
        match &self.0.entity {
            DocumentEntity::Node(entity) => entity.clone().into_py_any(py),
            DocumentEntity::Edge(entity) => entity.clone().into_py_any(py),
        }
    }

    /// The embedding of the document.
    ///
    /// Returns:
    ///     Optional[Embedding]: The embedding of the document if it was computed.
    #[getter]
    fn embedding(&self) -> PyEmbedding {
        PyEmbedding(self.0.embedding.clone())
    }
}

/// The embedding vector of a Document.
#[pyclass(
    name = "Embedding",
    module = "raphtory.vectors",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub struct PyEmbedding(pub Embedding);

impl Repr for PyEmbedding {
    fn repr(&self) -> String {
        format!("Embedding({})", self.0.repr())
    }
}

#[pymethods]
impl PyEmbedding {
    fn __repr__(&self) -> String {
        self.repr()
    }

    /// Returns the embedding as an Arrow array of floats.
    ///
    /// Returns:
    ///     Any: an `arro3.core.Array`, which `pyarrow.array()` accepts.
    fn to_arrow(&self) -> PyArray {
        PyArray::from_array_ref(Arc::new(self.0.inner().clone()))
    }
}

impl Repr for PyDocument {
    fn repr(&self) -> String {
        let repr = StructReprBuilder::new("Document");
        let with_entity = match &self.0.entity {
            DocumentEntity::Node(node) => repr.add_field("entity", node),
            DocumentEntity::Edge(edge) => repr.add_field("entity", edge),
        };
        with_entity
            .add_field("content", self.content())
            .add_field("embedding", self.embedding())
            .finish()
    }
}

#[pymethods]
impl PyDocument {
    fn __repr__(&self) -> String {
        self.repr()
    }
}
