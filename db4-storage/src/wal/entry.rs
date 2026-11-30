use raphtory_api::core::entities::{GidRef, LayerId, properties::prop::Prop};
use raphtory_core::{
    entities::{EID, VID},
    storage::timeindex::EventTime,
};

use crate::{
    error::StorageError,
    wal::{GraphReplay, GraphWalOps, LSN, TransactionID, no_wal::NoWal},
};

impl GraphWalOps for NoWal {
    type ReplayEntry = ();

    fn log_add_edge(
        &self,
        _transaction_id: TransactionID,
        _t: EventTime,
        _src_name: Option<GidRef<'_>>,
        _src_id: VID,
        _dst_name: Option<GidRef<'_>>,
        _dst_id: VID,
        _eid: EID,
        _props: Vec<(&str, usize, Prop)>,
        _layer_name: Option<&str>,
        _layer_id: LayerId,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_add_edge_metadata(
        &self,
        _transaction_id: TransactionID,
        _eid: EID,
        _layer_id: LayerId,
        _props: Vec<(&str, usize, Prop)>,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_delete_edge(
        &self,
        _transaction_id: TransactionID,
        _t: EventTime,
        _src_name: Option<GidRef<'_>>,
        _src_id: VID,
        _dst_name: Option<GidRef<'_>>,
        _dst_id: VID,
        _eid: EID,
        _layer_name: Option<&str>,
        _layer_id: LayerId,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_add_node(
        &self,
        _transaction_id: TransactionID,
        _t: EventTime,
        _node_name: Option<GidRef<'_>>,
        _node_id: VID,
        _node_type_and_id: Option<(&str, usize)>,
        _props: Vec<(&str, usize, Prop)>,
        _layer_name: Option<&str>,
        _layer_id: LayerId,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_delete_node(
        &self,
        _transaction_id: TransactionID,
        _t: EventTime,
        _node_name: Option<GidRef<'_>>,
        _node_id: VID,
        _layer_name: Option<&str>,
        _layer_id: LayerId,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_add_node_metadata(
        &self,
        _transaction_id: TransactionID,
        _vid: VID,
        _props: Vec<(&str, usize, Prop)>,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_set_node_type(
        &self,
        _transaction_id: TransactionID,
        _vid: VID,
        _node_type: &str,
        _node_type_id: usize,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_add_graph_props(
        &self,
        _transaction_id: TransactionID,
        _t: EventTime,
        _props: Vec<(&str, usize, Prop)>,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_add_graph_metadata(
        &self,
        _transaction_id: TransactionID,
        _props: Vec<(&str, usize, Prop)>,
    ) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_checkpoint(&self, _redo: Option<LSN>) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn log_shutdown_checkpoint(&self) -> Result<LSN, StorageError> {
        Ok(0)
    }

    fn read_checkpoint(&self, _lsn: LSN) -> Result<Option<LSN>, StorageError> {
        Err(StorageError::GenericFailure(
            "read_checkpoint is not supported for NoWAL".to_string(),
        ))
    }

    fn read_shutdown_checkpoint(&self, _lsn: LSN) -> Result<LSN, StorageError> {
        Err(StorageError::GenericFailure(
            "read_shutdown_checkpoint is not supported for NoWAL".to_string(),
        ))
    }

    fn replay_to_graph<G: GraphReplay>(
        &self,
        _graph: &mut G,
        _start: Option<LSN>,
    ) -> Result<LSN, StorageError> {
        panic!("NoWAL does not support replay")
    }
}
