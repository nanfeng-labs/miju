//! Store graph position and dependency task IDs in task metadata.
//!
//! Required entries identify the current node and topological position. Optional
//! entries record the predecessor, completed nodes, dependency task IDs and root
//! task ID. These values describe progress; they do not validate a graph or
//! execute nodes.

use std::{
    collections::{HashMap, HashSet},
    num::ParseIntError,
};

use miju_core::{
    error::BoxDynError,
    task::{
        metadata::{Metadata, MetadataError, MetadataStore},
        task_id::TaskId,
    },
};
use petgraph::graph::NodeIndex;
use serde::{Deserialize, Serialize};

use crate::task_id_metadata::{StoredTaskId, is_tagged};

/// Metadata stored in each node's task for workflow processing.
///
/// [`Self::new`] starts at node zero with `is_initial = true`; derived `Default`
/// instead uses `is_initial = false`. Neither locates an actual entry node.
///
/// Extracting metadata requires the current node and position. A missing
/// `is_initial` key defaults to `true`; a malformed value returns
/// [`GraphFlowContextError::ParseIsInitial`]. Injection writes ID fields as tagged JSON
/// with `miju_workflow.graph.task_id_encoding = 1`, preserving ID variants and
/// delimiters. Without that marker, extraction reads legacy comma-separated
/// `node=task_id` pairs and displayed root IDs; legacy variants and commas remain
/// ambiguous. Unknown encodings or unavailable typed ID features return an error.
/// Older workflow readers cannot read the tagged ID fields.
/// Node indices must fit in `u32`; the progress position remains `usize`.
///
/// Injection is not atomic. Duplicate keys return an error after earlier fields
/// are written.
/// Use a fresh metadata store for each injection.
#[derive(Debug, Deserialize, Serialize, Default)]
pub struct GraphFlowContext {
    /// Previous node executed in the Graph
    /// This is the source node that led to the current node's execution
    pub prev_node: Option<NodeIndex>,
    /// The current node being executed in the Graph
    pub current_node: NodeIndex,

    /// All nodes that have been completed in this execution
    pub completed_nodes: HashSet<NodeIndex>,

    /// Map of node indices to their task IDs for result lookup
    pub node_task_ids: HashMap<NodeIndex, TaskId>,

    /// Current position in the topological order
    pub current_position: usize,

    /// Whether this is the initial execution
    pub is_initial: bool,

    /// The original task ID that started this Graph execution
    pub root_task_id: Option<TaskId>,
}

impl Clone for GraphFlowContext {
    fn clone(&self) -> Self {
        Self {
            prev_node: self.prev_node,
            current_node: self.current_node,
            completed_nodes: self.completed_nodes.clone(),
            node_task_ids: self.node_task_ids.clone(),
            current_position: self.current_position,
            is_initial: self.is_initial,
            root_task_id: self.root_task_id.clone(),
        }
    }
}

impl GraphFlowContext {
    pub(crate) fn has_metadata(map: &MetadataStore) -> bool {
        [
            DAG_FLOW_PREV_NODE_KEY,
            DAG_FLOW_CURRENT_NODE_KEY,
            DAG_FLOW_COMPLETED_NODES_KEY,
            DAG_FLOW_NODE_TASK_IDS_KEY,
            DAG_FLOW_CURRENT_POSITION_KEY,
            DAG_FLOW_IS_INITIAL_KEY,
            DAG_FLOW_ROOT_TASK_ID_KEY,
            DAG_FLOW_TASK_ID_ENCODING_KEY,
        ]
        .iter()
        .any(|key| map.contains_key(key))
    }

    /// Create initial context at node zero with an optional root task ID.
    ///
    /// This does not inspect the graph or determine its entry node.
    #[must_use]
    pub fn new(root_task_id: Option<TaskId>) -> Self {
        Self {
            prev_node: None,
            current_node: NodeIndex::new(0),
            completed_nodes: HashSet::new(),
            node_task_ids: HashMap::new(),
            current_position: 0,
            is_initial: true,
            root_task_id,
        }
    }
    /// Get the recorded task IDs for the requested dependencies.
    ///
    /// Unknown nodes are omitted, repeated node indices collapse to one entry,
    /// and returned IDs are cloned. No completion check is performed.
    #[must_use]
    pub fn get_dependency_task_ids(
        &self,
        dependencies: &[NodeIndex],
    ) -> HashMap<NodeIndex, TaskId> {
        dependencies
            .iter()
            .filter_map(|dep| {
                self.node_task_ids
                    .get(dep)
                    .cloned()
                    .map(|task_id| (*dep, task_id))
            })
            .collect()
    }
}

const DAG_FLOW_PREV_NODE_KEY: &str = "miju_workflow.graph.prev_node";

const DAG_FLOW_CURRENT_NODE_KEY: &str = "miju_workflow.graph.current_node";

const DAG_FLOW_COMPLETED_NODES_KEY: &str = "miju_workflow.graph.completed_nodes";

const DAG_FLOW_NODE_TASK_IDS_KEY: &str = "miju_workflow.graph.node_task_ids";

const DAG_FLOW_CURRENT_POSITION_KEY: &str = "miju_workflow.graph.current_position";

const DAG_FLOW_IS_INITIAL_KEY: &str = "miju_workflow.graph.is_initial";

const DAG_FLOW_ROOT_TASK_ID_KEY: &str = "miju_workflow.graph.root_task_id";
const DAG_FLOW_TASK_ID_ENCODING_KEY: &str = "miju_workflow.graph.task_id_encoding";

/// An error representing an invalid [`GraphFlowContext`]
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GraphFlowContextError {
    /// Missing current node key
    #[error("missing key {DAG_FLOW_CURRENT_NODE_KEY}")]
    MissingCurrentNode,

    /// Missing current position key
    #[error("missing key {DAG_FLOW_CURRENT_POSITION_KEY}")]
    MissingCurrentPosition,

    /// Could not parse a node index
    #[error("could not parse node index")]
    ParseNodeIndex(#[from] ParseIntError),

    /// Could not parse a task_id
    #[error("could not parse task id: {0}")]
    ParseTaskId(BoxDynError),

    /// Could not parse `is_initial`
    #[error("could not parse {DAG_FLOW_IS_INITIAL_KEY}")]
    ParseIsInitial(#[from] std::str::ParseBoolError),

    /// Duplicate entry
    #[error("Duplicate entry: {0}")]
    DuplicateEntry(#[from] MetadataError),
}

impl Metadata for GraphFlowContext {
    type Error = GraphFlowContextError;

    fn extract(map: &MetadataStore) -> Result<Self, Self::Error> {
        let tagged = is_tagged(map.get(DAG_FLOW_TASK_ID_ENCODING_KEY))
            .map_err(GraphFlowContextError::ParseTaskId)?;
        let prev_node = map
            .get(DAG_FLOW_PREV_NODE_KEY)
            .map(|v| v.parse::<u32>())
            .transpose()?
            .map(NodeIndex::from);

        let current_node = map
            .get(DAG_FLOW_CURRENT_NODE_KEY)
            .ok_or(GraphFlowContextError::MissingCurrentNode)?
            .parse::<u32>()?;

        let completed_nodes = map
            .get(DAG_FLOW_COMPLETED_NODES_KEY)
            .map(|v| {
                v.split(',')
                    .filter(|s| !s.is_empty())
                    .map(|s| s.parse::<u32>().map(NodeIndex::from))
                    .collect::<Result<HashSet<_>, _>>()
            })
            .transpose()?
            .unwrap_or_default();

        let node_task_ids = map
            .get(DAG_FLOW_NODE_TASK_IDS_KEY)
            .map(|v| {
                if tagged {
                    return serde_json::from_str::<HashMap<String, StoredTaskId>>(v)
                        .map_err(|e| GraphFlowContextError::ParseTaskId(e.into()))?
                        .into_iter()
                        .map(|(node, id)| {
                            Ok((
                                NodeIndex::from(node.parse::<u32>()?),
                                id.into_task_id()
                                    .map_err(GraphFlowContextError::ParseTaskId)?,
                            ))
                        })
                        .collect();
                }
                v.split(',')
                    .filter(|s| !s.is_empty())
                    .map(|s| {
                        s.split_once('=')
                            .ok_or(GraphFlowContextError::ParseTaskId(
                                "Invalid delimiter".into(),
                            ))
                            .and_then(|(k, v)| {
                                let node = k
                                    .parse::<u32>()
                                    .map(NodeIndex::from)
                                    .map_err(GraphFlowContextError::ParseNodeIndex)?;
                                let task_id = v
                                    .parse::<TaskId>()
                                    .map_err(|e| GraphFlowContextError::ParseTaskId(e.into()))?;
                                Ok((node, task_id))
                            })
                    })
                    .collect::<Result<HashMap<_, _>, _>>()
            })
            .transpose()?
            .unwrap_or_default();

        let current_position = map
            .get(DAG_FLOW_CURRENT_POSITION_KEY)
            .ok_or(GraphFlowContextError::MissingCurrentPosition)?
            .parse::<usize>()?;

        let is_initial = map
            .get(DAG_FLOW_IS_INITIAL_KEY)
            .map(|v| v.parse::<bool>())
            .transpose()?
            .unwrap_or(true);

        let root_task_id = map
            .get(DAG_FLOW_ROOT_TASK_ID_KEY)
            .map(|v| {
                if tagged {
                    StoredTaskId::decode(v)
                } else {
                    v.parse::<TaskId>().map_err(Into::into)
                }
            })
            .transpose()
            .map_err(GraphFlowContextError::ParseTaskId)?;

        Ok(Self {
            prev_node,
            current_node: NodeIndex::from(current_node),
            completed_nodes,
            node_task_ids,
            current_position,
            is_initial,
            root_task_id,
        })
    }

    fn inject(&self, map: &mut MetadataStore) -> Result<(), GraphFlowContextError> {
        if let Some(prev_node) = self.prev_node {
            map.insert(DAG_FLOW_PREV_NODE_KEY, prev_node.index().to_string())?;
        }

        map.insert(
            DAG_FLOW_CURRENT_NODE_KEY,
            self.current_node.index().to_string(),
        )?;

        let completed_nodes = self
            .completed_nodes
            .iter()
            .map(|n| n.index())
            .collect::<Vec<_>>();

        map.insert(
            DAG_FLOW_COMPLETED_NODES_KEY,
            completed_nodes
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(","),
        )?;

        let node_task_ids = self
            .node_task_ids
            .iter()
            .map(|(k, v)| (k.index(), StoredTaskId::from(v)))
            .collect::<HashMap<_, _>>();

        map.insert(
            DAG_FLOW_NODE_TASK_IDS_KEY,
            serde_json::to_string(&node_task_ids)
                .map_err(|e| GraphFlowContextError::ParseTaskId(e.into()))?,
        )?;

        map.insert(
            DAG_FLOW_CURRENT_POSITION_KEY,
            self.current_position.to_string(),
        )?;

        map.insert(DAG_FLOW_IS_INITIAL_KEY, self.is_initial.to_string())?;

        if let Some(root_task_id) = &self.root_task_id {
            map.insert(
                DAG_FLOW_ROOT_TASK_ID_KEY,
                StoredTaskId::encode(root_task_id)
                    .map_err(|e| GraphFlowContextError::ParseTaskId(e.into()))?,
            )?;
        }
        map.insert(DAG_FLOW_TASK_ID_ENCODING_KEY, "1")?;
        Ok(())
    }
}
