pub mod metadata;

pub mod parquet;

mod serialise;

pub(crate) use serialise::save_to_folder;
pub use serialise::{StableDecode, StableEncode};
