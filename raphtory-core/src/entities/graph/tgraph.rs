use raphtory_api::core::storage::arc_str::ArcStr;
use std::fmt::Debug;
use thiserror::Error;

#[derive(Error, Debug)]
#[error("Invalid layer: {invalid_layer}. Valid layers: {valid_layers:?}{hint}")]
pub struct InvalidLayer {
    invalid_layer: ArcStr,
    valid_layers: Vec<String>,
    hint: &'static str,
}

impl InvalidLayer {
    pub fn new(invalid_layer: ArcStr, valid_layers: Vec<String>) -> Self {
        Self {
            invalid_layer,
            valid_layers,
            hint: "",
        }
    }

    /// The requested layer differs from the one this edge view is restricted to.
    pub fn for_edge(invalid_layer: ArcStr, edge_layer: ArcStr) -> Self {
        Self {
            hint: ". This edge view is limited to one layer. For add_edge, that's the layer it was added on. \
                   To write to another layer, get an unlayered edge with graph.edge(src, dst). \
                   Metadata requires the edge to exist on that layer.",
            ..Self::new(invalid_layer, vec![edge_layer.to_string()])
        }
    }
}
