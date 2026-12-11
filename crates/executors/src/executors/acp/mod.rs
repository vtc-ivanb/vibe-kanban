pub mod background_tasks;
pub mod client;
pub mod harness;
pub mod normalize_logs;
pub mod peer;
pub mod probe;
pub mod session;
pub mod session_activity;

use std::{fmt::Display, str::FromStr};

use agent_client_protocol::v1::schema;
pub use client::AcpClient;
pub use harness::{
    AcpAgentHarness, UNRESPONSIVE_AGENT_RESTART_PROMPT, is_unresponsive_agent_restart_prompt,
};
pub use normalize_logs::*;
pub use peer::AcpPeer;
pub use probe::{AcpSessionDefaults, probe_session_defaults};
use serde::{Deserialize, Serialize};
pub use session::SessionManager;
pub use session_activity::{IdleWait, SessionActivity};
use workspace_utils::approvals::ApprovalStatus;

/// Parsed event types for internal processing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AcpEvent {
    User(String),
    SessionStart(String),
    Message(schema::ContentBlock),
    Thought(schema::ContentBlock),
    ToolCall(schema::ToolCall),
    ToolUpdate(schema::ToolCallUpdate),
    Plan(schema::Plan),
    AvailableCommands(Vec<schema::AvailableCommand>),
    CurrentMode(schema::SessionModeId),
    RequestPermission(schema::RequestPermissionRequest),
    ApprovalRequested {
        tool_call_id: String,
        approval_id: String,
    },
    ApprovalResponse(ApprovalResponse),
    Error(String),
    /// Informational message from vibe-kanban itself, shown as a system message.
    Notice(String),
    Done(String),
    Other(schema::SessionNotification),
}

impl Display for AcpEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", serde_json::to_string(self).unwrap_or_default())
    }
}

impl FromStr for AcpEvent {
    type Err = serde_json::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        serde_json::from_str(s)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalResponse {
    pub tool_call_id: String,
    pub status: ApprovalStatus,
}
