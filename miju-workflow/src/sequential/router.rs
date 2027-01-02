use std::{collections::HashMap, time::Duration};

use miju_core::{
    backend::{Backend, WireFormatBackend},
    task::task_id::TaskId,
};
use serde::{Deserialize, Serialize};

use crate::SteppedService;

/// Router for workflow steps
#[derive(Debug, Default)]
pub struct WorkflowRouter<B>
where
    B: Backend + WireFormatBackend,
{
    pub(crate) steps: HashMap<usize, SteppedService<B::Compact>>,
}

impl<B> WorkflowRouter<B>
where
    B: Backend + WireFormatBackend,
{
    /// Create a new workflow router
    #[must_use]
    pub fn new() -> Self {
        Self {
            steps: HashMap::new(),
        }
    }
}
/// Result information for workflow steps
#[derive(Debug, Clone)]
pub struct StepResponse {
    /// Result produced by the step
    pub result: serde_json::Value,
    /// Optional ID of the next task to execute
    pub next_task_id: Option<TaskId>,
}

fn is_typed_task_id(id: &TaskId) -> bool {
    !matches!(id, TaskId::Int(_) | TaskId::String(_))
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(value: &bool) -> bool {
    !*value
}

impl Serialize for StepResponse {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Wire<'a> {
            result: &'a serde_json::Value,
            next_task_id: Option<&'a TaskId>,
            #[serde(skip_serializing_if = "is_false")]
            typed_next_task_id: bool,
        }
        Wire {
            result: &self.result,
            next_task_id: self.next_task_id.as_ref(),
            typed_next_task_id: self.next_task_id.as_ref().is_some_and(is_typed_task_id),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for StepResponse {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Wire {
            result: serde_json::Value,
            next_task_id: Option<TaskId>,
            #[serde(default)]
            typed_next_task_id: bool,
        }
        let wire = Wire::deserialize(deserializer)?;
        let next_task_id = match wire.next_task_id {
            Some(id) if wire.typed_next_task_id => {
                let text = id.to_string();
                let parsed: TaskId = text.parse().map_err(serde::de::Error::custom)?;
                if !is_typed_task_id(&parsed) {
                    return Err(serde::de::Error::custom(format!(
                        "unsupported typed task ID: {text}"
                    )));
                }
                Some(parsed)
            }
            other => other,
        };
        Ok(Self {
            result: wire.result,
            next_task_id,
        })
    }
}

/// Enum representing the possible transitions in a workflow
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub enum GoTo<T = ()> {
    /// Proceed to the next step with the given value
    Next(T),
    /// Delay the execution for the specified duration
    DelayFor(Duration, T),
    /// Break the workflow with the given value
    Break(T),
    /// Marks the workflow as done
    Done,
}
