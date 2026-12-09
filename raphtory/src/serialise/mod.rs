pub mod metadata;

pub mod parquet;

mod serialise;

pub(crate) use serialise::{save_to_folder, save_to_zip};
pub use serialise::{SaveFormat, StableDecode, StableEncode};
