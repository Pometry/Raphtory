use field_types::FieldName;
use serde::{Deserialize, Serialize};

/// Configuration for loading RDF documents.
#[derive(Debug, Default, Deserialize, PartialEq, Clone, Serialize, FieldName)]
pub struct RdfConfig {
    /// Triples per chunk of a document handed to the bulk loader. `None` means 65,536.
    pub chunk_rows: Option<usize>,
}
