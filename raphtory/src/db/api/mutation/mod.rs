mod addition_ops;
mod deletion_ops;
mod import_ops;
mod property_addition_ops;

use raphtory_api::core::{
    storage::timeindex::EventTime,
    utils::time::{InputTime, TryIntoInputTime},
};
use raphtory_storage::mutation::addition_ops::GraphMutationOps;

pub use addition_ops::AdditionOps;
use db4_graph::TemporalGraph;
pub use deletion_ops::DeletionOps;
pub use import_ops::ImportOps;
pub use property_addition_ops::PropertyAdditionOps;

pub trait IntoEvent {
    fn into_event(self, graph: &TemporalGraph) -> EventTime;
}

impl IntoEvent for InputTime {
    fn into_event(self, graph: &TemporalGraph) -> EventTime {
        match self {
            InputTime::Simple(t) => EventTime::new(t, graph.next_event_id()),
            InputTime::Indexed(t, secondary_index) => {
                graph.set_max_event_id(secondary_index);
                EventTime::new(t, secondary_index)
            }
        }
    }
}
