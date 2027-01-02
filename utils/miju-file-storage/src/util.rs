use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt::Debug};

use miju_core::task::{metadata::MetadataStore, task_id::TaskId};

/// Serialized task record passed between storage and its adapter.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawTask {
    pub(super) task_id: TaskId,
    pub(super) args: serde_json::Value,
    pub(super) ctx: MetadataStore,
    pub(super) result: Option<serde_json::Value>,
    /// Marks a stored `null` result, which a self-describing format otherwise
    /// writes exactly like a missing one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) null_result: bool,
    pub(super) idempotency_key: Option<String>,
    /// The attempts made when the result was stored, or 0 if they are unknown.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(super) attempt: usize,
    /// Marks a typed [`TaskId`] variant (`Uuid` or `Ulid`) so JSON reopening
    /// restores the original variant instead of `TaskId::String`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) typed_task_id: bool,
}

#[allow(clippy::trivially_copy_pass_by_ref)] // The signature that serde calls.
fn is_zero(attempt: &usize) -> bool {
    *attempt == 0
}

/// Flattens a `serde_json::Value` into a `BTreeMap<String, String>`.
///
/// Arrays and objects are flattened using dot notation.
///
/// `prefix` is prepended to every generated key.
///
/// Example:
///
/// prefix = Some("root")
///
/// {
///   "user": {
///     "name": "John"
///   }
/// }
///
/// becomes:
///
/// root.user.name => "John"
///
pub(crate) fn from_value(prefix: Option<&str>, value: &Value) -> BTreeMap<String, String> {
    fn recurse(prefix: Option<String>, value: &Value, output: &mut BTreeMap<String, String>) {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    let path = match &prefix {
                        Some(prefix) => format!("{prefix}.{key}"),
                        None => key.clone(),
                    };

                    recurse(Some(path), value, output);
                }
            }

            Value::Array(values) => {
                for (index, value) in values.iter().enumerate() {
                    let path = match &prefix {
                        Some(prefix) => format!("{prefix}.{index}"),
                        None => index.to_string(),
                    };

                    recurse(Some(path), value, output);
                }
            }

            Value::Null => {
                if let Some(prefix) = prefix {
                    output.insert(prefix, "null".to_owned());
                }
            }

            Value::Bool(v) => {
                if let Some(prefix) = prefix {
                    output.insert(prefix, v.to_string());
                }
            }

            Value::Number(v) => {
                if let Some(prefix) = prefix {
                    output.insert(prefix, v.to_string());
                }
            }

            Value::String(v) => {
                if let Some(prefix) = prefix {
                    output.insert(prefix, v.clone());
                }
            }
        }
    }

    let mut output = BTreeMap::new();

    recurse(prefix.map(|s| s.to_owned()), value, &mut output);

    output
}

/// Reconstructs a nested `serde_json::Value` from a flattened
/// `BTreeMap<String, String>`.
///
/// If `prefix` is provided, only matching keys are used and the prefix
/// is stripped before reconstruction.
///
/// Example:
///
/// root.user.name => "John"
///
/// with prefix Some("root")
///
/// becomes:
///
/// {
///   "user": {
///     "name": "John"
///   }
/// }
///
pub(crate) fn to_value(prefix: Option<&str>, map: &BTreeMap<String, String>) -> Value {
    fn parse_scalar(value: &str) -> Value {
        if value == "null" {
            Value::Null
        } else if value == "true" {
            Value::Bool(true)
        } else if value == "false" {
            Value::Bool(false)
        } else if let Ok(n) = value.parse::<i64>() {
            Value::Number(n.into())
        } else if let Ok(n) = value.parse::<f64>() {
            serde_json::Number::from_f64(n)
                .map(Value::Number)
                .unwrap_or_else(|| Value::String(value.to_owned()))
        } else {
            Value::String(value.to_owned())
        }
    }

    enum Node<'a> {
        Leaf(Value),
        Branch(BTreeMap<&'a str, Self>),
    }

    fn insert_node<'a>(node: &mut Node<'a>, parts: &[&'a str], value: Value) {
        if parts.is_empty() {
            *node = Node::Leaf(value);
            return;
        }
        if !matches!(node, Node::Branch(_)) {
            *node = Node::Branch(BTreeMap::new());
        }
        if let Node::Branch(children) = node {
            let child = children
                .entry(parts[0])
                .or_insert_with(|| Node::Branch(BTreeMap::new()));
            insert_node(child, &parts[1..], value);
        }
    }

    fn node_to_value(node: Node<'_>) -> Value {
        match node {
            Node::Leaf(value) => value,
            Node::Branch(children) => {
                if children.is_empty() {
                    return Value::Object(serde_json::Map::new());
                }
                let limit = children.len().saturating_add(64);
                let mut indices = Vec::with_capacity(children.len());
                let mut max_idx = 0usize;
                let mut all_indices = true;
                for &key in children.keys() {
                    match key.parse::<usize>().ok().filter(|i| i.to_string() == key) {
                        Some(idx) if idx < limit => {
                            max_idx = max_idx.max(idx);
                            indices.push(idx);
                        }
                        _ => {
                            all_indices = false;
                            break;
                        }
                    }
                }
                if all_indices {
                    let mut arr = vec![Value::Null; max_idx + 1];
                    for (idx, (_, child)) in indices.into_iter().zip(children) {
                        arr[idx] = node_to_value(child);
                    }
                    Value::Array(arr)
                } else {
                    let mut map = serde_json::Map::new();
                    for (key, child) in children {
                        map.insert(key.to_owned(), node_to_value(child));
                    }
                    Value::Object(map)
                }
            }
        }
    }

    let mut root = Node::Branch(BTreeMap::new());

    for (key, value) in map {
        let stripped = match prefix {
            Some(prefix) => {
                if key == prefix {
                    ""
                } else if let Some(rest) = key.strip_prefix(&format!("{prefix}.")) {
                    rest
                } else {
                    continue;
                }
            }

            None => key.as_str(),
        };

        if stripped.is_empty() {
            root = Node::Leaf(parse_scalar(value));
            continue;
        }

        let parts: Vec<&str> = stripped.split('.').collect();

        insert_node(&mut root, &parts, parse_scalar(value));
    }

    node_to_value(root)
}
