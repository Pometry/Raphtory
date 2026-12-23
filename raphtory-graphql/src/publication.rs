//! Optional workspace owner. Standalone servers continue to publish directly.
use crate::{model::graph::GqlGraphType, GQLError};
use async_graphql::{parser::types::ExecutableDocument, Context, ServerResult};
use std::{fs::File, sync::Arc};

pub type Publisher = Arc<dyn Publication>;

pub enum Create {
    Namespace,
    Empty(GqlGraphType),
    Upload(File),
}

/// The owner checks the parsed operation before any resolver runs, and publishes
/// the path only once its contents and permissions have been accepted together.
#[async_graphql::async_trait::async_trait]
pub trait Publication: Send + Sync {
    /// Only committed paths are visible to lookups and namespace listings.
    fn contains(&self, path: &str) -> bool;
    fn check(&self, document: &ExecutableDocument) -> ServerResult<()>;
    async fn create(&self, ctx: &Context<'_>, path: &str, source: Create) -> Result<(), GQLError>;
    /// Only versions already committed by the owner may be listed or activated.
    fn versions(&self, path: &str) -> Result<Vec<u32>, GQLError>;
    async fn reserve(&self, path: &str, source: u32) -> Result<Reservation, GQLError>;
    async fn finish(
        &self,
        path: &str,
        reservation: Reservation,
        activate: bool,
    ) -> Result<(), GQLError>;
    async fn activate(&self, path: &str, version: u32) -> Result<(), GQLError>;
    async fn shutdown(&self);
}

/// Pins the path until the stage is either discarded or committed.
pub struct Reservation {
    pub version: u32,
    pub guard: tokio::sync::OwnedMutexGuard<()>,
}
