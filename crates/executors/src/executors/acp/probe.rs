//! One-shot ACP handshake used to ask an agent what it offers before a
//! session is started.
//!
//! Discovery needs the agent's own answer — the models it can reach and the
//! session options it exposes depend on its configuration and credentials, not
//! on anything vibe-kanban ships. The full [`AcpAgentHarness`] is the wrong tool
//! for that: it owns session files, log normalisation and a prompt turn. This
//! module only initialises the connection and creates a session, then kills the
//! process.

use std::{path::Path, process::Stdio, time::Duration};

use agent_client_protocol::{self as acp, ByteStreams, v1::schema};
use tokio::{process::Command, sync::oneshot};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
use workspace_utils::command_ext::GroupSpawnNoWindowExt;

use crate::{
    command::{CmdOverrides, CommandParts},
    env::ExecutionEnv,
    executors::ExecutorError,
};

/// How long an agent gets to answer the discovery probe. Generous because the
/// first run may have to resolve `npx` and start a Node process.
const PROBE_TIMEOUT: Duration = Duration::from_secs(25);

/// What a fresh agent session reports about itself.
#[derive(Debug, Clone, Default)]
pub struct AcpSessionDefaults {
    pub modes: Option<schema::SessionModeState>,
    pub config_options: Vec<schema::SessionConfigOption>,
}

/// Initialise an ACP agent in `current_dir` and create (but never prompt) a
/// session, returning what that session advertises.
///
/// The process is killed as soon as the answer arrives. Creating a session is
/// enough to enumerate options; it does not run a turn.
pub async fn probe_session_defaults(
    current_dir: &Path,
    command_parts: CommandParts,
    env: &ExecutionEnv,
    cmd_overrides: &CmdOverrides,
) -> Result<AcpSessionDefaults, ExecutorError> {
    match tokio::time::timeout(
        PROBE_TIMEOUT,
        probe_inner(current_dir, command_parts, env, cmd_overrides),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(ExecutorError::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!(
                "ACP agent did not answer the discovery probe within {}s",
                PROBE_TIMEOUT.as_secs()
            ),
        ))),
    }
}

async fn probe_inner(
    current_dir: &Path,
    command_parts: CommandParts,
    env: &ExecutionEnv,
    cmd_overrides: &CmdOverrides,
) -> Result<AcpSessionDefaults, ExecutorError> {
    let (program_path, args) = command_parts.into_resolved().await?;
    let mut command = Command::new(program_path);
    command
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        // Nothing reads stderr here, so it must not be a pipe that can fill.
        .stderr(Stdio::null())
        .current_dir(current_dir)
        .env("NPM_CONFIG_LOGLEVEL", "error")
        .env("NODE_NO_WARNINGS", "1")
        .args(&args);

    env.clone()
        .with_profile(cmd_overrides)
        .apply_to_command(&mut command);

    let mut child = command.group_spawn_no_window()?;
    let stdout = child.inner().stdout.take().ok_or_else(|| {
        ExecutorError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "ACP child process has no stdout",
        ))
    })?;
    let stdin = child.inner().stdin.take().ok_or_else(|| {
        ExecutorError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "ACP child process has no stdin",
        ))
    })?;

    let (result_tx, result_rx) = oneshot::channel();
    let cwd = current_dir.to_path_buf();

    tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build runtime");

        rt.block_on(async move {
            let result = acp::Client
                .v1()
                .name("vibe-kanban-discovery")
                .connect_with(
                    ByteStreams::new(stdin.compat_write(), stdout.compat()),
                    async move |connection: acp::v1::ConnectionTo<acp::Agent>| {
                        connection
                            .send_request(schema::InitializeRequest::new(
                                acp::schema::ProtocolVersion::V1,
                            ))
                            .block_task()
                            .await?;
                        let response = connection
                            .send_request(schema::NewSessionRequest::new(cwd))
                            .block_task()
                            .await?;
                        Ok(AcpSessionDefaults {
                            modes: response.modes,
                            config_options: response.config_options.unwrap_or_default(),
                        })
                    },
                )
                .await;
            let _ = result_tx.send(result);
        });
    });

    let result = result_rx.await.map_err(|_| {
        ExecutorError::Io(std::io::Error::other(
            "ACP discovery probe was cancelled before answering",
        ))
    })?;

    // `kill_on_drop` reaps the process group now that nothing needs it.
    drop(child);

    result.map_err(|e| {
        ExecutorError::Io(std::io::Error::other(format!(
            "ACP discovery probe failed: {e}"
        )))
    })
}
