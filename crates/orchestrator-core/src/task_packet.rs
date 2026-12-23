//! The task packet: the contract between AutoSpec planning and agent execution
//! (spec sections 78, 79).
//!
//! The orchestrator delivers this to the harness. It never interprets the
//! contents.

use crate::CoreError;
use serde::{Deserialize, Serialize};

/// The one TaskPacket wire version this revision delivers (spec section 75).
pub const TASK_PACKET_API_VERSION: &str = "autospec.dev/task-packet/v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskPacket {
    /// Wire version of the packet. A packet that omits it predates versioning
    /// and is read as v1; it is written back without the field, so packets
    /// already materialized for a session keep their exact bytes.
    #[serde(
        default,
        rename = "apiVersion",
        skip_serializing_if = "Option::is_none"
    )]
    pub api_version: Option<String>,
    pub goal: String,
    #[serde(default, rename = "acceptanceCriteria")]
    pub acceptance_criteria: Vec<String>,
    #[serde(default, rename = "nonGoals")]
    pub non_goals: Vec<String>,
    #[serde(default, rename = "relevantContext")]
    pub relevant_context: Vec<String>,
    #[serde(default, rename = "requiredTests")]
    pub required_tests: Vec<String>,
    /// Name of the role skill the harness should load alongside the repository
    /// `AGENTS.md` (spec section 79).
    #[serde(skip_serializing_if = "Option::is_none", rename = "roleSkill")]
    pub role_skill: Option<String>,
}

impl TaskPacket {
    /// Rejects a packet whose declared version this revision cannot deliver.
    /// Only the version is checked: the task content stays opaque (spec
    /// sections 77, 78).
    pub fn validate_version(&self) -> Result<(), CoreError> {
        match self.api_version.as_deref() {
            None | Some(TASK_PACKET_API_VERSION) => Ok(()),
            Some(other) => Err(CoreError::UnsupportedTaskPacketVersion(other.to_owned())),
        }
    }
}
