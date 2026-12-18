//! The order server extensions are applied in, and the schema one gets from those before it.

use dynamic_graphql::{
    internal::Registry, Context, ExpandObject, ExpandObjectFields, Mutation, MutationFields,
};
use raphtory::prelude::Args;
use raphtory_graphql::{
    config::app_config::AppConfigBuilder,
    model::{MutRoot, QueryRoot},
    plugin::{
        schema::RegisterPlugin,
        server::{extension::ServerExtension, plugin::ServerPlugin},
    },
    register_cli_plugin,
    server::ServerError,
    GraphServer,
};
use serde_json::{json, Value};
use tempfile::tempdir;

/// The names of the extensions applied so far.
#[derive(Clone, Default)]
struct Applied(Vec<String>);

#[derive(clap::Args, Debug, Default, Clone)]
struct Named {
    #[arg(skip)]
    name: &'static str,
}

impl ServerExtension for Named {
    fn name(&self) -> &str {
        self.name
    }

    fn apply(&self, server: GraphServer) -> Result<GraphServer, ServerError> {
        let mut applied = server.schema_data::<Applied>().cloned().unwrap_or_default();
        applied.0.push(self.name.to_string());
        Ok(server.with_schema_data(applied))
    }

    fn apply_last(&self) -> bool {
        self.name == "last"
    }

    fn update_from_json(&mut self, _value: &Value) -> Result<(), ServerError> {
        Ok(())
    }

    fn to_json(&self) -> Result<Value, ServerError> {
        Ok(json!({}))
    }
}

#[derive(Copy, Clone)]
struct NamedPlugin(&'static str);

impl ServerPlugin for NamedPlugin {
    type Extension = Named;
    fn new(&self) -> Self::Extension {
        Named { name: self.0 }
    }
}

const LAST: NamedPlugin = NamedPlugin("last");
const ONE: NamedPlugin = NamedPlugin("one");
const TWO: NamedPlugin = NamedPlugin("two");

register_cli_plugin!(LAST);
register_cli_plugin!(ONE);
register_cli_plugin!(TWO);

fn server(order: Value) -> Result<GraphServer, ServerError> {
    let mut config = AppConfigBuilder::new();
    config.update_from_json(json!({ "plugin_order": order }))?;
    let work_dir = tempdir().unwrap();
    GraphServer::new(
        work_dir.path().to_path_buf(),
        Some(config.build()),
        Args::default(),
    )
}

fn applied(order: Value) -> Vec<String> {
    let server = server(order).unwrap();
    server.schema_data::<Applied>().unwrap().0.clone()
}

#[tokio::test]
async fn extensions_are_applied_in_the_configured_order() {
    assert_eq!(applied(json!([]))[2], "last");
    assert_eq!(applied(json!(["two"])), ["two", "one", "last"]);
    assert_eq!(applied(json!(["two", "two"])), ["two", "one", "last"]);
    assert_eq!(applied(json!(["last", "two"])), ["last", "two", "one"]);
}

#[tokio::test]
async fn an_unknown_extension_in_the_order_is_refused() {
    let error = server(json!(["tow"])).err().unwrap().to_string();
    assert!(error.contains("'tow'"), "{error}");
}

#[derive(Clone)]
struct AppliedSchema;

impl RegisterPlugin for AppliedSchema {
    fn register(&self, registry: Registry) -> Registry {
        registry
            .register::<AppliedQuery>()
            .register::<AppliedMutation>()
    }
}

#[derive(ExpandObject)]
struct AppliedQuery<'a>(&'a QueryRoot);

#[ExpandObjectFields]
impl<'a> AppliedQuery<'a> {
    fn applied(ctx: &Context) -> Vec<String> {
        ctx.data_unchecked::<Applied>().0.clone()
    }
}

#[derive(Mutation)]
struct AppliedMutation(MutRoot);

#[MutationFields]
impl AppliedMutation {
    fn apply() -> bool {
        true
    }
}

#[tokio::test]
async fn the_query_schema_has_the_plugins_so_far_and_no_mutations() {
    let order = json!(["one", "two", "last"]);
    let server = server(order.clone())
        .unwrap()
        .with_schema_plugin(AppliedSchema);
    let schema = server.query_schema(server.data().clone()).finish().unwrap();

    let result = schema.execute("{ applied }").await;
    assert_eq!(result.errors, vec![]);
    assert_eq!(
        result.data.into_json().unwrap(),
        json!({ "applied": order })
    );

    let result = schema.execute("mutation { apply }").await;
    assert_eq!(
        result.errors[0].message,
        "Schema is not configured for mutations."
    );
}
