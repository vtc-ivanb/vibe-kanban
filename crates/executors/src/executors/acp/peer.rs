//! Thin wrapper over an SDK v1 client connection.
//!
//! The harness drives a session with a handful of requests, and its tests use
//! the same calls against an in-process agent. [`SessionPeer`] keeps those call
//! sites independent of how the SDK builds a connection.
//!
//! Two requests are not in the current protocol schema but are still what the
//! installed agents accept: `session/set_model`, and `session/set_config_option`
//! with a plain string value. Qwen Code 0.27.3 rejects the newer
//! `{ type, value }` config value, and no agent has a replacement for setting a
//! model, so both are sent in the shapes the CLIs already accept.

use std::future::Future;

use agent_client_protocol::{
    self as acp, JsonRpcMessage, JsonRpcRequest, UntypedMessage, v1, v1::schema,
};
use serde::Serialize;

const SET_SESSION_MODEL_METHOD: &str = "session/set_model";
const SET_SESSION_CONFIG_OPTION_METHOD: &str = "session/set_config_option";

/// The requests the harness and its session setup issue through a connection.
pub(crate) trait SessionPeer {
    fn load_session(
        &self,
        request: schema::LoadSessionRequest,
    ) -> impl Future<Output = Result<schema::LoadSessionResponse, acp::Error>>;

    fn new_session(
        &self,
        request: schema::NewSessionRequest,
    ) -> impl Future<Output = Result<schema::NewSessionResponse, acp::Error>>;

    fn prompt(
        &self,
        request: schema::PromptRequest,
    ) -> impl Future<Output = Result<schema::PromptResponse, acp::Error>>;
}

/// A live ACP v1 connection to an agent.
#[derive(Clone)]
pub struct AcpPeer {
    connection: v1::ConnectionTo<acp::Agent>,
}

impl AcpPeer {
    pub fn new(connection: v1::ConnectionTo<acp::Agent>) -> Self {
        Self { connection }
    }

    pub async fn initialize(&self) -> Result<schema::InitializeResponse, acp::Error> {
        self.connection
            .send_request(schema::InitializeRequest::new(
                acp::schema::ProtocolVersion::V1,
            ))
            .block_task()
            .await
    }

    pub async fn set_model(
        &self,
        session_id: &schema::SessionId,
        model_id: &str,
    ) -> Result<(), acp::Error> {
        self.connection
            .send_request(SetSessionModelRequest::new(session_id.clone(), model_id))
            .block_task()
            .await
            .map(|_| ())
    }

    pub async fn set_mode(
        &self,
        session_id: &schema::SessionId,
        mode_id: &str,
    ) -> Result<(), acp::Error> {
        self.connection
            .send_request(schema::SetSessionModeRequest::new(
                session_id.clone(),
                mode_id.to_string(),
            ))
            .block_task()
            .await
            .map(|_| ())
    }

    /// Set a session configuration option using the string-valued form the
    /// installed agents accept.
    pub async fn set_config_option(
        &self,
        session_id: &schema::SessionId,
        config_id: &str,
        value: &str,
    ) -> Result<(), acp::Error> {
        self.connection
            .send_request(SetSessionConfigOptionRequest::new(
                session_id.clone(),
                config_id,
                value,
            ))
            .block_task()
            .await
            .map(|_| ())
    }

    pub fn cancel(&self, session_id: &schema::SessionId) -> Result<(), acp::Error> {
        self.connection
            .send_notification(schema::CancelNotification::new(session_id.clone()))
    }
}

impl SessionPeer for AcpPeer {
    fn load_session(
        &self,
        request: schema::LoadSessionRequest,
    ) -> impl Future<Output = Result<schema::LoadSessionResponse, acp::Error>> {
        let connection = self.connection.clone();
        async move { connection.send_request(request).block_task().await }
    }

    fn new_session(
        &self,
        request: schema::NewSessionRequest,
    ) -> impl Future<Output = Result<schema::NewSessionResponse, acp::Error>> {
        let connection = self.connection.clone();
        async move { connection.send_request(request).block_task().await }
    }

    fn prompt(
        &self,
        request: schema::PromptRequest,
    ) -> impl Future<Output = Result<schema::PromptResponse, acp::Error>> {
        let connection = self.connection.clone();
        async move { connection.send_request(request).block_task().await }
    }
}

/// `session/set_model` as agents still implement it.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SetSessionModelRequest {
    session_id: schema::SessionId,
    model_id: String,
}

impl SetSessionModelRequest {
    fn new(session_id: schema::SessionId, model_id: impl Into<String>) -> Self {
        Self {
            session_id,
            model_id: model_id.into(),
        }
    }
}

impl JsonRpcMessage for SetSessionModelRequest {
    fn matches_method(method: &str) -> bool {
        method == SET_SESSION_MODEL_METHOD
    }

    fn method(&self) -> &str {
        SET_SESSION_MODEL_METHOD
    }

    fn to_untyped_message(&self) -> Result<UntypedMessage, acp::Error> {
        UntypedMessage::new(SET_SESSION_MODEL_METHOD, self)
    }

    fn parse_message(_method: &str, _params: &serde_json::Value) -> Result<Self, acp::Error> {
        Err(acp::Error::method_not_found())
    }
}

impl JsonRpcRequest for SetSessionModelRequest {
    type Response = serde_json::Value;
}

/// `session/set_config_option` with a plain string value, the shape shipped
/// agents validate.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SetSessionConfigOptionRequest {
    session_id: schema::SessionId,
    config_id: String,
    value: String,
}

impl SetSessionConfigOptionRequest {
    fn new(
        session_id: schema::SessionId,
        config_id: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        Self {
            session_id,
            config_id: config_id.into(),
            value: value.into(),
        }
    }
}

impl JsonRpcMessage for SetSessionConfigOptionRequest {
    fn matches_method(method: &str) -> bool {
        method == SET_SESSION_CONFIG_OPTION_METHOD
    }

    fn method(&self) -> &str {
        SET_SESSION_CONFIG_OPTION_METHOD
    }

    fn to_untyped_message(&self) -> Result<UntypedMessage, acp::Error> {
        UntypedMessage::new(SET_SESSION_CONFIG_OPTION_METHOD, self)
    }

    fn parse_message(_method: &str, _params: &serde_json::Value) -> Result<Self, acp::Error> {
        Err(acp::Error::method_not_found())
    }
}

impl JsonRpcRequest for SetSessionConfigOptionRequest {
    type Response = serde_json::Value;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_requests_keep_the_wire_shapes_agents_accept() {
        let model = SetSessionModelRequest::new(schema::SessionId::new("s1"), "qwen3.8-max");
        assert_eq!(
            model.to_untyped_message().unwrap().params,
            serde_json::json!({"sessionId": "s1", "modelId": "qwen3.8-max"})
        );

        let option = SetSessionConfigOptionRequest::new(
            schema::SessionId::new("s1"),
            "reasoning_effort",
            "high",
        );
        assert_eq!(
            option.to_untyped_message().unwrap().params,
            serde_json::json!({"sessionId": "s1", "configId": "reasoning_effort", "value": "high"})
        );
    }

    /// Exercises the legacy setters against the installed Qwen CLI. Run
    /// manually: `cargo test -p executors live_legacy_setters -- --ignored`.
    #[tokio::test]
    #[ignore = "requires the Qwen CLI and a configured account"]
    async fn live_legacy_setters_are_accepted() {
        use std::process::Stdio;

        use agent_client_protocol::ByteStreams;
        use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

        let mut child = tokio::process::Command::new("npx")
            .args(["-y", "@qwen-code/qwen-code@0.27.3", "--acp"])
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .env("NODE_NO_WARNINGS", "1")
            .current_dir(std::env::temp_dir())
            .spawn()
            .expect("spawn qwen");
        let stdout = child.stdout.take().expect("stdout");
        let stdin = child.stdin.take().expect("stdin");

        let (result_tx, result_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _ = acp::Client
                .v1()
                .name("vibe-kanban-test")
                .connect_with(
                    ByteStreams::new(stdin.compat_write(), stdout.compat()),
                    async move |connection: v1::ConnectionTo<acp::Agent>| {
                        let peer = AcpPeer::new(connection);
                        let result = async {
                            peer.initialize().await?;
                            let response = peer
                                .new_session(schema::NewSessionRequest::new(std::env::temp_dir()))
                                .await?;
                            peer.set_model(&response.session_id, "qwen3.8-max(openai)")
                                .await?;
                            peer.set_config_option(
                                &response.session_id,
                                "reasoning_effort",
                                "high",
                            )
                            .await?;
                            Ok::<_, acp::Error>(())
                        }
                        .await;
                        let _ = result_tx.send(result);
                        std::future::pending::<()>().await;
                        Ok(())
                    },
                )
                .await;
        });

        let result = tokio::time::timeout(std::time::Duration::from_secs(40), result_rx)
            .await
            .expect("probe timed out")
            .expect("probe cancelled");
        handle.abort();
        result.expect("legacy setters should be accepted");
    }
}
