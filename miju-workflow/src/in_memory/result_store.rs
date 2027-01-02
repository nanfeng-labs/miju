use std::{
    sync::{Arc, atomic::AtomicU64},
    task::Waker,
};

use dashmap::DashMap;
use miju_core::{backend::TaskResult, task::task_id::TaskId};

use crate::in_memory::stream::WaitId;

/// Shared task results and wake registrations used by the in-memory backend.
#[derive(Debug, Clone)]
pub struct ResultStore {
    pub(super) results: Arc<DashMap<TaskId, TaskResult<serde_json::Value>>>,
    pub(super) next_id: Arc<AtomicU64>,
    pub(super) wakers: Arc<DashMap<WaitId, Waker>>,
}

impl Default for ResultStore {
    fn default() -> Self {
        Self {
            results: Arc::new(DashMap::new()),
            wakers: Arc::new(DashMap::new()),
            next_id: Default::default(),
        }
    }
}

impl ResultStore {
    /// Store a result and wake all registered result streams.
    pub fn insert(&self, task_id: TaskId, result: TaskResult<serde_json::Value>) {
        self.results.insert(task_id, result);
        self.wake_all();
    }

    /// Clone the stored result for a task, if present.
    #[must_use]
    pub fn get(&self, task_id: &TaskId) -> Option<TaskResult<serde_json::Value>> {
        self.results.get(task_id).map(|a| a.clone())
    }

    /// Remove and return the stored result for a task, if present.
    #[must_use]
    pub fn remove(&self, task_id: &TaskId) -> Option<TaskResult<serde_json::Value>> {
        self.results.remove(task_id).map(|(_, v)| v)
    }

    /// Remove all stored results.
    pub fn clear(&self) {
        self.results.clear();
    }

    /// Returns the number of stored results.
    #[must_use]
    pub fn len(&self) -> usize {
        self.results.len()
    }

    /// Returns `true` if no results are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.results.is_empty()
    }

    /// Register or replace the waker associated with a result stream.
    pub fn register_waker(&self, id: WaitId, waker: &Waker) {
        self.wakers.insert(id, waker.clone());
    }

    fn wake_all(&self) {
        let ids: Vec<WaitId> = self.wakers.iter().map(|e| *e.key()).collect();

        for id in ids {
            if let Some((_, waker)) = self.wakers.remove(&id) {
                waker.wake_by_ref();
            }
        }
    }
}
