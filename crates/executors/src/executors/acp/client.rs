use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use agent_client_protocol::{self as acp, v1::schema};
use tokio::sync::{Mutex, Notify, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};
use workspace_utils::approvals::ApprovalStatus;

use crate::{
    approvals::{ExecutorApprovalError, ExecutorApprovalService},
    executors::acp::{AcpEvent, ApprovalResponse},
};

/// ACP client state: turns agent messages into [`AcpEvent`]s and resolves
/// permission requests through the configured approval service.
#[derive(Clone)]
pub struct AcpClient {
    event_tx: mpsc::UnboundedSender<AcpEvent>,
    approvals: Option<Arc<dyn ExecutorApprovalService>>,
    feedback_queue: Arc<Mutex<Vec<String>>>,
    cancel: CancellationToken,
    replaying_history: Arc<AtomicBool>,
    final_message_after_tool: Arc<AtomicBool>,
    turn_had_tools: Arc<AtomicBool>,
    processed_notifications: Arc<AtomicUsize>,
    notification_processed: Arc<Notify>,
    replayed_notifications: Arc<AtomicUsize>,
    replay_notification_processed: Arc<Notify>,
}

impl AcpClient {
    /// Create a new ACP client
    pub fn new(
        event_tx: mpsc::UnboundedSender<AcpEvent>,
        approvals: Option<Arc<dyn ExecutorApprovalService>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            event_tx,
            approvals,
            feedback_queue: Arc::new(Mutex::new(Vec::new())),
            cancel,
            replaying_history: Arc::new(AtomicBool::new(false)),
            final_message_after_tool: Arc::new(AtomicBool::new(false)),
            turn_had_tools: Arc::new(AtomicBool::new(false)),
            processed_notifications: Arc::new(AtomicUsize::new(0)),
            notification_processed: Arc::new(Notify::new()),
            replayed_notifications: Arc::new(AtomicUsize::new(0)),
            replay_notification_processed: Arc::new(Notify::new()),
        }
    }

    pub fn reset_turn_message(&self) {
        self.turn_had_tools.store(false, Ordering::Release);
        self.final_message_after_tool
            .store(false, Ordering::Release);
    }

    pub fn turn_had_tools(&self) -> bool {
        self.turn_had_tools.load(Ordering::Acquire)
    }

    pub async fn drain_notifications(&self, expected: usize) {
        loop {
            let notified = self.notification_processed.notified();
            if self.processed_notifications.load(Ordering::Acquire) >= expected {
                return;
            }
            notified.await;
        }
    }

    pub fn has_final_message(&self) -> bool {
        self.final_message_after_tool.load(Ordering::Acquire)
    }

    pub fn set_history_replay(&self, replaying: bool) {
        self.replaying_history.store(replaying, Ordering::Release);
    }

    pub async fn wait_for_replayed_notifications(&self, expected: usize) {
        while self.replayed_notifications.load(Ordering::Acquire) < expected {
            self.replay_notification_processed.notified().await;
        }
    }

    /// Emit an event as if it came from the agent session.
    pub fn record_event(&self, event: AcpEvent) {
        self.send_event(event);
    }

    pub fn record_user_prompt_event(&self, prompt: &str) {
        self.send_event(AcpEvent::User(prompt.to_string()));
    }

    /// Send an event to the event channel
    fn send_event(&self, event: AcpEvent) {
        if let Err(e) = self.event_tx.send(event) {
            warn!("Failed to send ACP event: {}", e);
        }
    }

    /// Queue a user feedback message to be sent after a denial.
    pub async fn enqueue_feedback(&self, message: String) {
        let trimmed = message.trim().to_string();
        if !trimmed.is_empty() {
            let mut q = self.feedback_queue.lock().await;
            q.push(trimmed);
        }
    }

    /// Drain and return queued feedback messages.
    pub async fn drain_feedback(&self) -> Vec<String> {
        let mut q = self.feedback_queue.lock().await;
        q.drain(..).collect()
    }

    /// Handle a `session/update` notification from the agent.
    pub fn handle_session_notification(
        &self,
        args: schema::SessionNotification,
    ) -> Result<(), acp::Error> {
        self.processed_notifications.fetch_add(1, Ordering::AcqRel);
        self.notification_processed.notify_one();
        if self.replaying_history.load(Ordering::Acquire) {
            self.replayed_notifications.fetch_add(1, Ordering::AcqRel);
            self.replay_notification_processed.notify_one();
            return Ok(());
        }

        match &args.update {
            schema::SessionUpdate::AgentMessageChunk(chunk) => {
                let has_content = match &chunk.content {
                    schema::ContentBlock::Text(text) => !text.text.trim().is_empty(),
                    _ => true,
                };
                if has_content {
                    self.final_message_after_tool.store(true, Ordering::Release);
                }
            }
            schema::SessionUpdate::ToolCall(_) => {
                self.turn_had_tools.store(true, Ordering::Release);
                self.final_message_after_tool
                    .store(false, Ordering::Release);
            }
            _ => {}
        }

        // Convert to typed events
        let event = match args.update {
            schema::SessionUpdate::AgentMessageChunk(chunk) => {
                Some(AcpEvent::Message(chunk.content))
            }
            schema::SessionUpdate::AgentThoughtChunk(chunk) => {
                Some(AcpEvent::Thought(chunk.content))
            }
            schema::SessionUpdate::ToolCall(tc) => Some(AcpEvent::ToolCall(tc)),
            schema::SessionUpdate::ToolCallUpdate(update) => Some(AcpEvent::ToolUpdate(update)),
            schema::SessionUpdate::Plan(plan) => Some(AcpEvent::Plan(plan)),
            _ => Some(AcpEvent::Other(args)),
        };

        if let Some(event) = event {
            self.send_event(event);
        }

        Ok(())
    }

    /// Resolve a `session/request_permission` request through the approval
    /// service (or auto-approve when none is configured).
    pub async fn request_permission(
        &self,
        args: schema::RequestPermissionRequest,
    ) -> Result<schema::RequestPermissionResponse, acp::Error> {
        self.send_event(AcpEvent::RequestPermission(args.clone()));

        if self.approvals.is_none() {
            // Auto-approve with best available option when no approval service is configured
            let chosen_option = args
                .options
                .iter()
                .find(|o| matches!(o.kind, schema::PermissionOptionKind::AllowAlways))
                .or_else(|| {
                    args.options
                        .iter()
                        .find(|o| matches!(o.kind, schema::PermissionOptionKind::AllowOnce))
                })
                .or_else(|| args.options.first());

            let outcome = if let Some(opt) = chosen_option {
                debug!("Auto-approving permission with option: {}", opt.option_id);
                schema::RequestPermissionOutcome::Selected(schema::SelectedPermissionOutcome::new(
                    opt.option_id.clone(),
                ))
            } else {
                warn!("No permission options available, cancelling");
                schema::RequestPermissionOutcome::Cancelled
            };

            return Ok(schema::RequestPermissionResponse::new(outcome));
        }

        let tool_call_id = args.tool_call.tool_call_id.0.to_string();
        let tool_name = args.tool_call.fields.title.as_deref().unwrap_or("tool");
        let approval_service = self
            .approvals
            .as_ref()
            .ok_or(ExecutorApprovalError::ServiceUnavailable)
            .map_err(|_| acp::Error::invalid_request())?;

        let approval_id = match approval_service.create_tool_approval(tool_name).await {
            Ok(id) => id,
            Err(err) => return self.handle_approval_error(err, &tool_call_id),
        };

        self.send_event(AcpEvent::ApprovalRequested {
            tool_call_id: tool_call_id.clone(),
            approval_id: approval_id.clone(),
        });

        let status = match approval_service
            .wait_tool_approval(&approval_id, self.cancel.clone())
            .await
        {
            Ok(s) => s,
            Err(err) => return self.handle_approval_error(err, &tool_call_id),
        };

        // Map our ApprovalStatus to ACP outcome
        let outcome = match &status {
            ApprovalStatus::Approved => {
                let chosen = args
                    .options
                    .iter()
                    .find(|o| matches!(o.kind, schema::PermissionOptionKind::AllowOnce));
                if let Some(opt) = chosen {
                    schema::RequestPermissionOutcome::Selected(
                        schema::SelectedPermissionOutcome::new(opt.option_id.clone()),
                    )
                } else {
                    tracing::error!("No suitable approval option found, cancelling");
                    return Err(acp::Error::invalid_request());
                }
            }
            ApprovalStatus::Denied { reason } => {
                // If user provided a reason, queue it to send after denial
                if let Some(feedback) = reason.as_ref() {
                    self.enqueue_feedback(feedback.clone()).await;
                }
                let chosen = args
                    .options
                    .iter()
                    .find(|o| matches!(o.kind, schema::PermissionOptionKind::RejectOnce));
                if let Some(opt) = chosen {
                    schema::RequestPermissionOutcome::Selected(
                        schema::SelectedPermissionOutcome::new(opt.option_id.clone()),
                    )
                } else {
                    warn!("No permission options for denial, cancelling");
                    schema::RequestPermissionOutcome::Cancelled
                }
            }
            ApprovalStatus::TimedOut => {
                warn!("Approval timed out");
                schema::RequestPermissionOutcome::Cancelled
            }
            ApprovalStatus::Pending => {
                // This should not occur after waiter resolves
                warn!("Approval resolved to Pending");
                schema::RequestPermissionOutcome::Cancelled
            }
        };

        self.send_event(AcpEvent::ApprovalResponse(ApprovalResponse {
            tool_call_id: tool_call_id.clone(),
            status: status.clone(),
        }));

        Ok(schema::RequestPermissionResponse::new(outcome))
    }

    fn handle_approval_error(
        &self,
        err: ExecutorApprovalError,
        tool_call_id: &str,
    ) -> Result<schema::RequestPermissionResponse, acp::Error> {
        if let ExecutorApprovalError::Cancelled = err {
            debug!("ACP approval cancelled for tool_call_id={}", tool_call_id);
            Ok(schema::RequestPermissionResponse::new(
                schema::RequestPermissionOutcome::Cancelled,
            ))
        } else {
            tracing::error!(
                "ACP approval wait failed for tool_call_id={}: {err}",
                tool_call_id
            );
            self.send_event(AcpEvent::ApprovalResponse(ApprovalResponse {
                tool_call_id: tool_call_id.to_string(),
                status: ApprovalStatus::TimedOut,
            }));
            Err(acp::Error::internal_error())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn final_message_ignores_whitespace_and_replayed_history() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let client = AcpClient::new(tx, None, CancellationToken::new());
        client
            .handle_session_notification(notification("  "))
            .unwrap();
        assert!(!client.has_final_message());
        client
            .handle_session_notification(notification("Finished"))
            .unwrap();
        assert!(client.has_final_message());
        client.reset_turn_message();
        client.set_history_replay(true);
        client
            .handle_session_notification(notification("Old response"))
            .unwrap();
        assert!(!client.has_final_message());
    }

    #[tokio::test]
    async fn late_tool_updates_preserve_final_response() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let client = AcpClient::new(tx, None, CancellationToken::new());
        let tool: schema::SessionNotification = serde_json::from_value(serde_json::json!({
            "sessionId": "session",
            "update": {"sessionUpdate": "tool_call", "toolCallId": "tool", "title": "test"}
        }))
        .unwrap();
        client.handle_session_notification(tool).unwrap();
        assert!(client.turn_had_tools());
        assert!(!client.has_final_message());
        client
            .handle_session_notification(notification("Done"))
            .unwrap();
        let update = serde_json::from_value(serde_json::json!({
            "sessionId": "session",
            "update": {"sessionUpdate": "tool_call_update", "toolCallId": "tool", "status": "completed"}
        })).unwrap();
        client.handle_session_notification(update).unwrap();
        assert!(client.has_final_message());
        client.drain_notifications(3).await;
        client.reset_turn_message();
        assert!(!client.turn_had_tools());
        assert!(!client.has_final_message());
    }

    fn notification(text: &str) -> schema::SessionNotification {
        schema::SessionNotification::new(
            "session",
            schema::SessionUpdate::AgentMessageChunk(schema::ContentChunk::new(
                schema::ContentBlock::Text(schema::TextContent::new(text)),
            )),
        )
    }

    #[tokio::test]
    async fn replayed_history_is_not_forwarded_again() {
        let (event_tx, mut event_rx) = mpsc::unbounded_channel();
        let client = AcpClient::new(event_tx, None, CancellationToken::new());

        client.set_history_replay(true);
        client
            .handle_session_notification(notification("old"))
            .unwrap();
        assert!(event_rx.try_recv().is_err());

        client.set_history_replay(false);
        client
            .handle_session_notification(notification("new"))
            .unwrap();
        assert!(matches!(
            event_rx.recv().await,
            Some(AcpEvent::Message(schema::ContentBlock::Text(content))) if content.text == "new"
        ));
    }
}
