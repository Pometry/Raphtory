use dynamic_graphql::{Enum, OneOfInput};
use raphtory::core::utils::time::{AlignmentUnit, Interval, TryIntoInterval};
use raphtory_api::core::utils::time::ParseTimeError;
use std::str::FromStr;

pub mod collection;
pub mod edge;
pub mod edges;
pub mod filter_expr_input;
pub mod filtering;
#[allow(clippy::module_inception)]
pub mod graph;
pub mod history;
pub mod meta_graph;
pub mod mutable_graph;
pub mod namespace;
pub mod namespace_filtering;
pub mod namespaced_item;
pub mod nested_edges;
pub mod node;
pub mod node_id;
pub mod node_state;
pub mod nodes;
pub mod path_from_graph;
pub mod path_from_node;
pub mod property;
pub mod timeindex;
pub mod windowset;

#[cfg(feature = "vectors")]
pub mod vector_selection;

#[cfg(feature = "vectors")]
pub mod vectorised_graph;

#[cfg(feature = "vectors")]
pub mod document;

#[cfg(feature = "rdf")]
pub mod rdf_graph;

/// How a graph interprets its updates over time.
#[derive(Enum, Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[graphql(name = "GraphType")]
pub enum GqlGraphType {
    /// Values carry forward until overwritten or deleted.
    Persistent,
    /// Every update is a point-in-time event.
    Event,
}

impl GqlGraphType {
    /// The GraphQL enum literal for this variant, for splicing into a query.
    /// Unquoted by design — GraphQL enum values are not strings.
    pub fn as_gql(&self) -> &'static str {
        match self {
            GqlGraphType::Persistent => "PERSISTENT",
            GqlGraphType::Event => "EVENT",
        }
    }
}

impl FromStr for GqlGraphType {
    type Err = String;

    /// Parses the GraphQL literal. The error names the accepted values,
    /// because this is the boundary where a caller's string (a Python
    /// argument, a config value) becomes a typed graph model.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "EVENT" => Ok(GqlGraphType::Event),
            "PERSISTENT" => Ok(GqlGraphType::Persistent),
            other => Err(format!(
                "invalid graph type `{other}`: expected \"EVENT\" or \"PERSISTENT\""
            )),
        }
    }
}

/// A window or step size. Set exactly one of `duration` or `epoch`.
#[derive(OneOfInput, Clone)]
pub enum WindowDuration {
    /// A calendar duration as text, e.g. `"1 day"` or `"2 hours and 30 minutes"`.
    /// Valid units are year(s), month(s), week(s), day(s), hour(s), minute(s),
    /// second(s) and millisecond(s).
    Duration(String),
    /// A fixed number of milliseconds.
    Epoch(u64),
}

impl TryFrom<WindowDuration> for Interval {
    type Error = ParseTimeError;

    fn try_from(value: WindowDuration) -> Result<Self, Self::Error> {
        match value {
            WindowDuration::Duration(temporal) => temporal.try_into_interval(),
            WindowDuration::Epoch(discrete) => discrete.try_into_interval(),
        }
    }
}

/// Alignment unit used to align window boundaries.
#[derive(Enum, Copy, Clone, Eq, PartialEq)]
#[graphql(name = "AlignmentUnit")]
pub enum GqlAlignmentUnit {
    /// No alignment.
    Unaligned, // note that there is no functional difference between millisecond and unaligned for the time being
    /// Align to the millisecond.
    Millisecond,
    /// Align to the start of a second.
    Second,
    /// Align to the start of a minute.
    Minute,
    /// Align to the start of an hour.
    Hour,
    /// Align to the start of a day.
    Day,
    /// Align to the start of a week.
    Week,
    /// Align to the start of a month.
    Month,
    /// Align to the start of a year.
    Year,
}

impl From<GqlAlignmentUnit> for AlignmentUnit {
    fn from(unit: GqlAlignmentUnit) -> Self {
        match unit {
            GqlAlignmentUnit::Unaligned => AlignmentUnit::Unaligned,
            GqlAlignmentUnit::Millisecond => AlignmentUnit::Millisecond,
            GqlAlignmentUnit::Second => AlignmentUnit::Second,
            GqlAlignmentUnit::Minute => AlignmentUnit::Minute,
            GqlAlignmentUnit::Hour => AlignmentUnit::Hour,
            GqlAlignmentUnit::Day => AlignmentUnit::Day,
            GqlAlignmentUnit::Week => AlignmentUnit::Week,
            GqlAlignmentUnit::Month => AlignmentUnit::Month,
            GqlAlignmentUnit::Year => AlignmentUnit::Year,
        }
    }
}
