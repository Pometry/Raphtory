pub mod metadata;

pub mod parquet;

mod serialise;

pub use serialise::{is_saved_graph, SaveFormat, StableDecode, StableEncode};
pub(crate) use serialise::{save_to_bytes, save_to_folder, save_to_zip};
