pub mod metadata;

pub mod parquet;

mod serialise;

pub use serialise::{is_native_zip, StableDecode, StableEncode};
