//! Serializable records describing graph node outcomes.
//!
//! Responses carry JSON values and, for branching or pending dependencies,
//! mappings from node indices to task IDs. These are data records; creating one
//! does not enqueue tasks or wait for dependencies.

use std::collections::HashMap;

use miju_core::task::task_id::TaskId;
use petgraph::graph::NodeIndex;
use serde::{Deserialize, Serialize};

/// Response from Graph execution step
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum GraphNodeResponse {
    /// Entry nodes have been fanned out
    EntryFanOut {
        /// Map of node indices to their task IDs
        node_task_ids: HashMap<NodeIndex, TaskId>,
    },
    /// Next tasks have been fanned out
    FanOut {
        /// Result of the current task
        response: serde_json::Value,
        /// Map of node indices to their task IDs
        node_task_ids: HashMap<NodeIndex, TaskId>,
    },
    /// Next task has been enqueued
    EnqueuedNext {
        /// Result of the current task
        result: serde_json::Value,
    },
    /// Waiting for dependencies to complete
    WaitingForDependencies {
        /// Map of pending dependency node indices to their task IDs
        pending_dependencies: HashMap<NodeIndex, TaskId>,
    },

    /// Graph execution is complete
    Complete {
        /// Result of the final task
        result: serde_json::Value,
    },
}

fn is_typed_id(id: &TaskId) -> bool {
    !matches!(id, TaskId::Int(_) | TaskId::String(_))
}

fn typed_keys(map: &HashMap<NodeIndex, TaskId>) -> Vec<NodeIndex> {
    map.iter()
        .filter(|(_, id)| is_typed_id(id))
        .map(|(node, _)| *node)
        .collect()
}

fn restore_typed_ids<E: serde::de::Error>(
    mut map: HashMap<NodeIndex, TaskId>,
    typed: Vec<NodeIndex>,
) -> Result<HashMap<NodeIndex, TaskId>, E> {
    for node in typed {
        if let Some(id) = map.get_mut(&node) {
            let text = id.to_string();
            let parsed: TaskId = text.parse().map_err(E::custom)?;
            if !is_typed_id(&parsed) {
                return Err(E::custom(format!("unsupported typed task ID: {text}")));
            }
            *id = parsed;
        }
    }
    Ok(map)
}

impl Serialize for GraphNodeResponse {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        enum Wire<'a> {
            EntryFanOut {
                node_task_ids: &'a HashMap<NodeIndex, TaskId>,
                #[serde(skip_serializing_if = "Vec::is_empty")]
                typed_node_task_ids: Vec<NodeIndex>,
            },
            FanOut {
                response: &'a serde_json::Value,
                node_task_ids: &'a HashMap<NodeIndex, TaskId>,
                #[serde(skip_serializing_if = "Vec::is_empty")]
                typed_node_task_ids: Vec<NodeIndex>,
            },
            EnqueuedNext {
                result: &'a serde_json::Value,
            },
            WaitingForDependencies {
                pending_dependencies: &'a HashMap<NodeIndex, TaskId>,
                #[serde(skip_serializing_if = "Vec::is_empty")]
                typed_pending_dependencies: Vec<NodeIndex>,
            },
            Complete {
                result: &'a serde_json::Value,
            },
        }
        let wire = match self {
            Self::EntryFanOut { node_task_ids } => Wire::EntryFanOut {
                node_task_ids,
                typed_node_task_ids: typed_keys(node_task_ids),
            },
            Self::FanOut {
                response,
                node_task_ids,
            } => Wire::FanOut {
                response,
                node_task_ids,
                typed_node_task_ids: typed_keys(node_task_ids),
            },
            Self::EnqueuedNext { result } => Wire::EnqueuedNext { result },
            Self::WaitingForDependencies {
                pending_dependencies,
            } => Wire::WaitingForDependencies {
                pending_dependencies,
                typed_pending_dependencies: typed_keys(pending_dependencies),
            },
            Self::Complete { result } => Wire::Complete { result },
        };
        wire.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for GraphNodeResponse {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        enum Wire {
            EntryFanOut {
                node_task_ids: HashMap<NodeIndex, TaskId>,
                #[serde(default)]
                typed_node_task_ids: Vec<NodeIndex>,
            },
            FanOut {
                response: serde_json::Value,
                node_task_ids: HashMap<NodeIndex, TaskId>,
                #[serde(default)]
                typed_node_task_ids: Vec<NodeIndex>,
            },
            EnqueuedNext {
                result: serde_json::Value,
            },
            WaitingForDependencies {
                pending_dependencies: HashMap<NodeIndex, TaskId>,
                #[serde(default)]
                typed_pending_dependencies: Vec<NodeIndex>,
            },
            Complete {
                result: serde_json::Value,
            },
        }
        match Wire::deserialize(deserializer)? {
            Wire::EntryFanOut {
                node_task_ids,
                typed_node_task_ids,
            } => Ok(Self::EntryFanOut {
                node_task_ids: restore_typed_ids(node_task_ids, typed_node_task_ids)?,
            }),
            Wire::FanOut {
                response,
                node_task_ids,
                typed_node_task_ids,
            } => Ok(Self::FanOut {
                response,
                node_task_ids: restore_typed_ids(node_task_ids, typed_node_task_ids)?,
            }),
            Wire::EnqueuedNext { result } => Ok(Self::EnqueuedNext { result }),
            Wire::WaitingForDependencies {
                pending_dependencies,
                typed_pending_dependencies,
            } => Ok(Self::WaitingForDependencies {
                pending_dependencies: restore_typed_ids(
                    pending_dependencies,
                    typed_pending_dependencies,
                )?,
            }),
            Wire::Complete { result } => Ok(Self::Complete { result }),
        }
    }
}
