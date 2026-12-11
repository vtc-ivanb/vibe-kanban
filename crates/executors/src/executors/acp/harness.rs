use std::{
    future::Future,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use agent_client_protocol as acp;
use agent_client_protocol::v1::schema as proto;
use command_group::AsyncGroupChild;
use futures::StreamExt;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::mpsc,
};
use tokio_util::{
    compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt},
    io::ReaderStream,
    sync::CancellationToken,
};
use tracing::error;
use workspace_utils::{
    approvals::ApprovalStatus, command_ext::GroupSpawnNoWindowExt, stream_lines::LinesStreamExt,
};

use super::{
    AcpClient, SessionManager,
    background_tasks::{self, AfterTurn, BackgroundTaskTracker, StdoutObserver, WaitPolicy},
    peer::{AcpPeer, SessionPeer},
    session_activity::{IdleWait, SessionActivity},
};
use crate::{
    approvals::ExecutorApprovalService,
    command::{CmdOverrides, CommandParts},
    env::ExecutionEnv,
    executors::{ExecutorError, ExecutorExitResult, SpawnedChild, acp::AcpEvent},
};

/// Reusable harness for ACP-based conns (Gemini, Qwen, etc.)
pub struct AcpAgentHarness {
    session_namespace: String,
    model: Option<String>,
    mode: Option<String>,
    /// Session configuration options applied after the session is created,
    /// as `(configId, value)` pairs (ACP `session/set_config_option`).
    config_options: Vec<(String, String)>,
    wait_for_background_tasks: bool,
    retry_unanswered_prompts: bool,
    session_activity_home: Option<PathBuf>,
}

impl Default for AcpAgentHarness {
    fn default() -> Self {
        // Keep existing behavior for Gemini
        Self::new()
    }
}

impl AcpAgentHarness {
    /// Create a harness with the default Gemini namespace
    pub fn new() -> Self {
        Self {
            session_namespace: "gemini_sessions".to_string(),
            model: None,
            mode: None,
            config_options: Vec::new(),
            wait_for_background_tasks: false,
            retry_unanswered_prompts: false,
            session_activity_home: None,
        }
    }

    /// Create a harness with a custom session namespace (e.g. for Qwen)
    pub fn with_session_namespace(namespace: impl Into<String>) -> Self {
        Self {
            session_namespace: namespace.into(),
            model: None,
            mode: None,
            config_options: Vec::new(),
            wait_for_background_tasks: false,
            retry_unanswered_prompts: false,
            session_activity_home: None,
        }
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_mode(mut self, mode: impl Into<String>) -> Self {
        self.mode = Some(mode.into());
        self
    }

    /// Select a session configuration option once the session exists, for
    /// agents that expose choices such as reasoning effort over ACP instead of
    /// a command-line flag.
    pub fn with_config_option(
        mut self,
        config_id: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.config_options.push((config_id.into(), value.into()));
        self
    }

    /// Keep the turn going while background tasks the agent started are
    /// still running, instead of letting them be killed when it ends. Relies
    /// on Kimi Code's background task output and a POSIX shell, so it only
    /// takes effect on unix; see [`background_tasks`].
    pub fn with_background_task_wait(mut self) -> Self {
        self.wait_for_background_tasks = true;
        self
    }

    /// Resend a prompt the agent answers with `end_turn` without sending a
    /// single session update, a bounded number of times. See
    /// [`UNANSWERED_PROMPT_RETRY_DELAYS`].
    pub fn with_unanswered_prompt_retry(mut self) -> Self {
        self.retry_unanswered_prompts = true;
        self
    }

    /// Watch the agent's own session log to wait for turns it starts by
    /// itself (Kimi Code's background-task notifications) instead of probing
    /// them with prompts. `home` is the agent's home directory, where the
    /// per-session log lives. Falls back to [`UNANSWERED_PROMPT_RETRY_DELAYS`]
    /// when the log cannot be found.
    pub fn with_session_activity(mut self, home: impl Into<PathBuf>) -> Self {
        self.session_activity_home = Some(home.into());
        self
    }

    pub fn apply_overrides(&mut self, executor_config: &crate::profile::ExecutorConfig) {
        if let Some(model_id) = &executor_config.model_id {
            self.model = Some(model_id.clone());
        }

        if let Some(agent_id) = &executor_config.agent_id {
            self.mode = Some(agent_id.clone());
        }
    }

    pub async fn spawn_with_command(
        &self,
        current_dir: &Path,
        prompt: String,
        command_parts: CommandParts,
        env: &ExecutionEnv,
        cmd_overrides: &CmdOverrides,
        approvals: Option<std::sync::Arc<dyn ExecutorApprovalService>>,
    ) -> Result<SpawnedChild, ExecutorError> {
        let (program_path, args) = command_parts.into_resolved().await?;
        let mut command = Command::new(program_path);
        command
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .current_dir(current_dir)
            .env("NPM_CONFIG_LOGLEVEL", "error")
            .env("NODE_NO_WARNINGS", "1")
            .args(&args);

        env.clone()
            .with_profile(cmd_overrides)
            .apply_to_command(&mut command);

        let mut child = command.group_spawn_no_window()?;

        let (exit_tx, exit_rx) = tokio::sync::oneshot::channel::<ExecutorExitResult>();
        let cancel = CancellationToken::new();

        Self::bootstrap_acp_connection(
            &mut child,
            current_dir.to_path_buf(),
            None,
            None,
            prompt,
            Some(exit_tx),
            self.session_namespace.clone(),
            self.model.clone(),
            self.mode.clone(),
            self.config_options.clone(),
            self.wait_for_background_tasks,
            self.retry_unanswered_prompts,
            self.session_activity_home.clone(),
            approvals,
            cancel.clone(),
        )
        .await?;

        Ok(SpawnedChild {
            child,
            exit_signal: Some(exit_rx),
            cancel: Some(cancel),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_follow_up_with_command(
        &self,
        current_dir: &Path,
        prompt: String,
        session_id: &str,
        reset_to_message_id: Option<&str>,
        command_parts: CommandParts,
        env: &ExecutionEnv,
        cmd_overrides: &CmdOverrides,
        approvals: Option<std::sync::Arc<dyn ExecutorApprovalService>>,
    ) -> Result<SpawnedChild, ExecutorError> {
        let (program_path, args) = command_parts.into_resolved().await?;
        let mut command = Command::new(program_path);
        command
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .current_dir(current_dir)
            .env("NPM_CONFIG_LOGLEVEL", "error")
            .env("NODE_NO_WARNINGS", "1")
            .args(&args);

        env.clone()
            .with_profile(cmd_overrides)
            .apply_to_command(&mut command);

        let mut child = command.group_spawn_no_window()?;

        let (exit_tx, exit_rx) = tokio::sync::oneshot::channel::<ExecutorExitResult>();
        let cancel = CancellationToken::new();

        Self::bootstrap_acp_connection(
            &mut child,
            current_dir.to_path_buf(),
            Some(session_id.to_string()),
            reset_to_message_id.map(str::to_string),
            prompt,
            Some(exit_tx),
            self.session_namespace.clone(),
            self.model.clone(),
            self.mode.clone(),
            self.config_options.clone(),
            self.wait_for_background_tasks,
            self.retry_unanswered_prompts,
            self.session_activity_home.clone(),
            approvals,
            cancel.clone(),
        )
        .await?;

        Ok(SpawnedChild {
            child,
            exit_signal: Some(exit_rx),
            cancel: Some(cancel),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn bootstrap_acp_connection(
        child: &mut AsyncGroupChild,
        cwd: PathBuf,
        existing_session: Option<String>,
        reset_to_message_id: Option<String>,
        prompt: String,
        exit_signal: Option<tokio::sync::oneshot::Sender<ExecutorExitResult>>,
        session_namespace: String,
        model: Option<String>,
        mode: Option<String>,
        config_options: Vec<(String, String)>,
        wait_for_background_tasks: bool,
        retry_unanswered_prompts: bool,
        session_activity_home: Option<PathBuf>,
        approvals: Option<std::sync::Arc<dyn ExecutorApprovalService>>,
        cancel: CancellationToken,
    ) -> Result<(), ExecutorError> {
        let agent_pid = child.id();
        let background_tasks =
            (wait_for_background_tasks && cfg!(unix)).then(BackgroundTaskTracker::default);

        // Take child's stdio for ACP wiring
        let orig_stdout = child.inner().stdout.take().ok_or_else(|| {
            ExecutorError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "Child process has no stdout",
            ))
        })?;
        let orig_stdin = child.inner().stdin.take().ok_or_else(|| {
            ExecutorError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "Child process has no stdin",
            ))
        })?;

        // Create a fresh stdout pipe for logs
        let writer = crate::stdout_dup::create_stdout_pipe_writer(child)?;
        let shared_writer = Arc::new(tokio::sync::Mutex::new(writer));
        let (log_tx, mut log_rx) = mpsc::unbounded_channel::<String>();

        // Spawn log -> stdout writer task
        tokio::spawn(async move {
            while let Some(line) = log_rx.recv().await {
                let mut data = line.into_bytes();
                data.push(b'\n');
                let mut w = shared_writer.lock().await;
                let _ = w.write_all(&data).await;
            }
        });

        // ACP client STDIO
        let (mut to_acp_writer, acp_incoming_reader) = tokio::io::duplex(64 * 1024);
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

        // Process stdout -> ACP
        let replay_tracker = Arc::new(ProtocolReplayTracker::default());
        let stdout_replay_tracker = replay_tracker.clone();
        let stdout_shutdown_rx = shutdown_rx.clone();
        let mut stdout_observer = background_tasks.clone().map(StdoutObserver::new);
        tokio::spawn(async move {
            let mut stdout = BufReader::new(orig_stdout);
            let mut line = String::new();
            loop {
                if *stdout_shutdown_rx.borrow() {
                    break;
                }
                line.clear();
                match stdout.read_line(&mut line).await {
                    Ok(0) => break,
                    Ok(_) => {
                        // Observe before forwarding, so tool updates are tracked
                        // before the ACP connection can resolve a later response.
                        if let Some(observer) = &mut stdout_observer {
                            observer.observe(line.as_bytes());
                        }
                        stdout_replay_tracker.record(&line);
                        let _ = to_acp_writer.write_all(line.as_bytes()).await;
                    }
                    Err(_) => break,
                }
            }
        });

        // ACP crate expects futures::AsyncRead + AsyncWrite, use tokio compat to adapt tokio::io::AsyncRead + Write
        let (acp_out_writer, acp_out_reader) = tokio::io::duplex(64 * 1024);
        let outgoing = acp_out_writer.compat_write();
        let incoming = acp_incoming_reader.compat();

        // Process ACP -> stdin
        let stdin_shutdown_rx = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut child_stdin = orig_stdin;
            let mut lines = ReaderStream::new(acp_out_reader)
                .map(|res| res.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
                .lines();
            while let Some(result) = lines.next().await {
                if *stdin_shutdown_rx.borrow() {
                    break;
                }
                match result {
                    Ok(line) => {
                        // Use \r\n on Windows for compatibility with buggy ACP implementations
                        const LINE_ENDING: &str = if cfg!(windows) { "\r\n" } else { "\n" };
                        let line = line + LINE_ENDING;
                        if let Err(err) = child_stdin.write_all(line.as_bytes()).await {
                            tracing::debug!("Failed to write to child stdin {err}");
                            break;
                        }
                        let _ = child_stdin.flush().await;
                    }
                    Err(err) => {
                        tracing::debug!("ACP stdin line error {err}");
                        break;
                    }
                }
            }
        });

        let exit_signal_tx: ExitSignal = Arc::new(std::sync::Mutex::new(exit_signal));

        let exit_signal_for_supervisor = exit_signal_tx.clone();
        let session_task = tokio::task::spawn_blocking(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build runtime");

            rt.block_on(async move {
                // Typed events available for future use; raw lines forwarded and persisted
                let (event_tx, mut event_rx) =
                    mpsc::unbounded_channel::<crate::executors::acp::AcpEvent>();

                // Create session manager
                let session_manager = match SessionManager::new(session_namespace) {
                    Ok(sm) => sm,
                    Err(e) => {
                        error!("Failed to create session manager: {}", e);
                        // Nothing else will report completion on this path.
                        if let Some(tx) = take_exit_signal(&exit_signal_tx) {
                            let _ = tx.send(ExecutorExitResult::Failure);
                        }
                        return;
                    }
                };
                let session_manager = std::sync::Arc::new(session_manager);

                // Create ACP client with approvals support
                let client = AcpClient::new(event_tx, approvals.clone(), cancel.clone());

                // The forwarder needs the session id, which only exists once the
                // session is created; events queue in the channel until then.
                let (session_info_tx, session_info_rx) =
                    tokio::sync::oneshot::channel::<(AcpPeer, String, String)>();
                let forwarder = {
                    let app_tx = log_tx.clone();
                    let session_manager = session_manager.clone();
                    tokio::spawn(async move {
                        let Ok((peer, display_session_id, acp_session_id)) = session_info_rx.await
                        else {
                            return;
                        };
                        while let Some(event) = event_rx.recv().await {
                            if let AcpEvent::ApprovalResponse(resp) = &event
                                && let ApprovalStatus::Denied {
                                    reason: Some(reason),
                                } = &resp.status
                                && !reason.trim().is_empty()
                            {
                                let _ = peer.cancel(&proto::SessionId::new(
                                    acp_session_id.clone(),
                                ));
                            }

                            let line = event.to_string();
                            // Forward to stdout
                            let _ = app_tx.send(line.clone());
                            // Persist to session file
                            let _ = session_manager.append_raw_line(&display_session_id, &line);
                        }
                    })
                };

                let notification_client = client.clone();
                let request_client = client.clone();
                let exit_signal_for_session = exit_signal_tx.clone();
                let result = acp::Client
                    .v1()
                    .name("vibe-kanban")
                    .on_receive_notification(
                        async move |notification: proto::SessionNotification, _cx| {
                            notification_client.handle_session_notification(notification)
                        },
                        agent_client_protocol::on_receive_notification!(),
                    )
                    .on_receive_request(
                        async move |request: proto::RequestPermissionRequest, responder, cx| {
                            let client = request_client.clone();
                            // Answering waits for the user, so keep it out of
                            // the dispatch loop.
                            cx.spawn(async move {
                                match client.request_permission(request).await {
                                    Ok(response) => responder.respond(response),
                                    Err(e) => responder.respond_with_error(e),
                                }
                            })?;
                            Ok(())
                        },
                        agent_client_protocol::on_receive_request!(),
                    )
                    .connect_with(
                        acp::ByteStreams::new(outgoing, incoming),
                        async move |connection: acp::v1::ConnectionTo<acp::Agent>| {
                            let peer = AcpPeer::new(connection);
                            client.record_user_prompt_event(&prompt);

                            let Some(initialize_response) =
                                unless_cancelled(&cancel, peer.initialize()).await
                            else {
                                return finish_cancelled(&exit_signal_for_session);
                            };
                            let initialize_response = match initialize_response {
                                Ok(response) => response,
                                Err(e) => {
                                    report_startup_failure(
                                        &log_tx,
                                        &exit_signal_for_session,
                                        "initialize",
                                        &e,
                                    );
                                    return Ok(());
                                }
                            };

                            let Some(session) = unless_cancelled(
                                &cancel,
                                establish_session(
                                    &peer,
                                    &session_manager,
                                    &cwd,
                                    existing_session,
                                    reset_to_message_id.as_deref(),
                                    &prompt,
                                    initialize_response.agent_capabilities.load_session,
                                    Some(replay_tracker.clone()),
                                    &client,
                                ),
                            )
                            .await
                            else {
                                return finish_cancelled(&exit_signal_for_session);
                            };
                            let SessionSetup {
                                acp_session_id,
                                display_session_id,
                                prompt_to_send,
                            } = match session {
                                Ok(session) => session,
                                Err(e) => {
                                    report_startup_failure(
                                        &log_tx,
                                        &exit_signal_for_session,
                                        "create session",
                                        &e,
                                    );
                                    return Ok(());
                                }
                            };

                            // Emit session ID
                            let _ = log_tx.send(
                                AcpEvent::SessionStart(display_session_id.clone()).to_string(),
                            );

                            let session_id = proto::SessionId::new(acp_session_id.clone());
                            if let Some(model) = model.clone() {
                                let Some(result) =
                                    unless_cancelled(&cancel, peer.set_model(&session_id, &model))
                                        .await
                                else {
                                    return finish_cancelled(&exit_signal_for_session);
                                };
                                if let Err(e) = result {
                                    error!("Failed to set session model: {}", e);
                                }
                            }
                            if let Some(mode) = mode.clone() {
                                let Some(result) =
                                    unless_cancelled(&cancel, peer.set_mode(&session_id, &mode))
                                        .await
                                else {
                                    return finish_cancelled(&exit_signal_for_session);
                                };
                                if let Err(e) = result {
                                    error!("Failed to set session mode: {}", e);
                                }
                            }

                            // Choices the agent only exposes inside a session,
                            // such as reasoning effort. A rejected value leaves
                            // the agent on its default, which is preferable to
                            // failing the turn.
                            for (config_id, value) in config_options {
                                let Some(result) = unless_cancelled(
                                    &cancel,
                                    peer.set_config_option(&session_id, &config_id, &value),
                                )
                                .await
                                else {
                                    return finish_cancelled(&exit_signal_for_session);
                                };
                                if let Err(e) = result {
                                    error!(
                                        "Failed to set session config option {config_id}={value}: {e}"
                                    );
                                }
                            }

                            let _ = session_info_tx.send((
                                peer.clone(),
                                display_session_id.clone(),
                                acp_session_id.clone(),
                            ));

                            let session_activity = session_activity_home.as_ref().map(|home| {
                                SessionActivity::new(
                                    home.clone(),
                                    acp_session_id.clone(),
                                    cwd.clone(),
                                )
                            });

                            let unanswered_prompt_retry_delays: &[Duration] =
                                if retry_unanswered_prompts {
                                    &UNANSWERED_PROMPT_RETRY_DELAYS
                                } else {
                                    &[]
                                };
                            // A process started to recover from an unresponsive
                            // agent must not ask for another restart; the cap is one.
                            let restart_on_exhaustion =
                                restart_on_exhaustion(retry_unanswered_prompts, &prompt);
                            let outcome = PromptLoop {
                                conn: &peer,
                                client: &client,
                                replay_tracker: &replay_tracker,
                                log_tx: &log_tx,
                                cancel: &cancel,
                                session_id: &acp_session_id,
                                background_tasks: background_tasks.as_ref(),
                                session_activity: session_activity.as_ref(),
                                agent_pid,
                                unanswered_prompt_retry_delays,
                                restart_on_exhaustion,
                            }
                            .run(prompt_to_send)
                            .await;

                            // Cancel session work before cleanup so the agent cannot keep
                            // starting background tasks while their process groups are stopped.
                            let _ = peer.cancel(&session_id);

                            if let Some(tracker) = &background_tasks {
                                background_tasks::stop_background_tasks(tracker, agent_pid).await;
                            }

                            // Notify container of completion
                            if let Some(tx) = take_exit_signal(&exit_signal_for_session) {
                                let _ = tx.send(outcome.exit_result(&display_session_id));
                            }

                            Ok(())
                        },
                    )
                    .await;

                if let Err(e) = result {
                    tracing::debug!("ACP connection ended: {e}");
                    if let Some(tx) = take_exit_signal(&exit_signal_tx) {
                        let _ = tx.send(ExecutorExitResult::Failure);
                    }
                }

                let _ = shutdown_tx.send(true);
                let _ = forwarder.await;
            });
        });

        // A panic in the session task would otherwise leave the execution
        // waiting for a completion that never arrives.
        tokio::spawn(async move {
            if let Err(e) = session_task.await {
                error!("ACP session task failed: {e}");
                if let Some(tx) = take_exit_signal(&exit_signal_for_supervisor) {
                    let _ = tx.send(ExecutorExitResult::Failure);
                }
            }
        });

        Ok(())
    }
}

struct SessionSetup {
    acp_session_id: String,
    display_session_id: String,
    prompt_to_send: String,
}

/// Completion signal shared with the connection driver, so a transport
/// failure outside the session work can still fail the execution.
type ExitSignal = Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<ExecutorExitResult>>>>;

fn take_exit_signal(
    signal: &ExitSignal,
) -> Option<tokio::sync::oneshot::Sender<ExecutorExitResult>> {
    signal
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take()
}

/// Resolves to `None` if the execution is cancelled while `future` is pending,
/// so startup cannot outlive a stop request.
async fn unless_cancelled<T>(
    cancel: &CancellationToken,
    future: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        _ = cancel.cancelled() => None,
        value = future => Some(value),
    }
}

/// Completion for a run cancelled before the prompt loop started. A cancelled
/// execution counts as completed elsewhere in the harness.
fn finish_cancelled(exit_signal: &ExitSignal) -> Result<(), acp::Error> {
    tracing::debug!("ACP execution cancelled before the prompt loop");
    if let Some(tx) = take_exit_signal(exit_signal) {
        let _ = tx.send(ExecutorExitResult::Success);
    }
    Ok(())
}

/// Pauses before resending a prompt the agent left unanswered, one per retry.
///
/// Kimi Code starts a turn of its own to deliver background task
/// notifications (for example the one `TaskStop` produces), and its ACP
/// server forwards nothing from such a turn. A prompt that reaches it while
/// that turn is starting is answered at once with `end_turn` and no session
/// update; the automatic turn then runs unseen until the execution ends and
/// kills it. A prompt sent afterwards is queued behind that turn, also
/// settles with an empty `end_turn`, and runs invisibly as well.
///
/// That automatic turn is a full agent turn: in recorded Kimi sessions its
/// LLM steps took ~14 s at the median and 36 s at p90, and the turn reads the
/// finished task's output before answering. Retrying after a couple of
/// seconds therefore lands inside the turn every time (sessions restarted
/// after 7 s routinely showed the notification turn's first request still
/// running). Worse, every retry that lands inside the turn is itself queued
/// as another full invisible turn, which extends the busy window.
///
/// The pauses below are a heuristic sized for that: the first should clear a
/// typical one- or two-step notification turn, and the later ones leave room
/// for the invisible turns the earlier probes queued. A turn that still
/// outlasts them ends in a restart.
const UNANSWERED_PROMPT_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(30),
    Duration::from_secs(120),
    Duration::from_secs(420),
];

/// Upper bound on waiting for a hidden agent turn before treating the process
/// as unresponsive. Only used when the agent's session log can be watched.
const SESSION_ACTIVITY_WAIT_TIMEOUT: Duration = Duration::from_secs(20 * 60);

const SILENT_TURN_RECOVERY_PROMPT: &str = "Your last turn ended after tool activity without a final response. Review the original request and latest tool results. Continue any unfinished work, resolve or explain test failures and timeouts, and provide a final response describing the outcome and any remaining blockers.";

/// Sent to a fresh agent process that resumes the saved session after the
/// previous process stopped answering prompts (see
/// [`ExecutorExitResult::RestartRequested`]). It replaces the original request
/// instead of replaying it: earlier work may already have run, so the agent
/// has to check what happened before doing anything again.
///
/// The container identifies restart processes by this exact prefix, so it
/// must stay stable.
pub const UNRESPONSIVE_AGENT_RESTART_PROMPT: &str = "The previous agent process stopped responding (it repeatedly ended turns without any output) and was restarted, resuming this session. Earlier work from this session may already have been carried out, partially or fully. Before doing anything else, inspect the current state: review the conversation history, the files in the workspace, git status and recent commits, and the output of any commands or background tasks you started. Do not blindly repeat commands or side effects (edits, commits, pushes, installs, messages, deployments) that may already have happened; only redo a step after confirming it did not take effect. Then complete the original task from this session and finish with a final response describing what was already done, what you did now, and any remaining blockers.";

const UNRESPONSIVE_AGENT_RESTART_NOTICE: &str = "Agent repeatedly ended without responding; restarting the agent process to resume the session.";

/// True if `prompt` starts a process meant to recover an unresponsive agent.
pub fn is_unresponsive_agent_restart_prompt(prompt: &str) -> bool {
    // Executors may append profile text to the prompt, never prepend.
    prompt
        .trim_start()
        .starts_with(UNRESPONSIVE_AGENT_RESTART_PROMPT)
}

/// Whether a process should ask to be replaced once it stops answering. Only
/// agents with unanswered prompt retries do, and a process that is already
/// such a replacement never does, so there is at most one restart.
fn restart_on_exhaustion(retry_unanswered_prompts: bool, prompt: &str) -> bool {
    retry_unanswered_prompts && !is_unresponsive_agent_restart_prompt(prompt)
}

/// How a prompt loop ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PromptOutcome {
    /// Finished normally, or stopped because the execution was cancelled.
    Completed,
    /// Failed with nothing left to try.
    Failed,
    /// The agent stopped answering prompts; a fresh process resuming the
    /// session should take over.
    RestartRequested,
}

impl PromptOutcome {
    /// `session_id` is the session this execution reported to Vibe Kanban,
    /// which a replacement process has to resume.
    fn exit_result(self, session_id: &str) -> ExecutorExitResult {
        match self {
            Self::Completed => ExecutorExitResult::Success,
            Self::Failed => ExecutorExitResult::Failure,
            Self::RestartRequested => ExecutorExitResult::RestartRequested {
                session_id: session_id.to_string(),
            },
        }
    }
}

/// Sends prompts until a turn ends with nothing left to follow up on.
struct PromptLoop<'a, P> {
    conn: &'a P,
    client: &'a AcpClient,
    replay_tracker: &'a ProtocolReplayTracker,
    log_tx: &'a mpsc::UnboundedSender<String>,
    cancel: &'a CancellationToken,
    session_id: &'a str,
    background_tasks: Option<&'a BackgroundTaskTracker>,
    /// Watches the agent's own session log for turns that ACP does not
    /// forward (Kimi Code's background-task notifications).
    session_activity: Option<&'a SessionActivity>,
    agent_pid: Option<u32>,
    unanswered_prompt_retry_delays: &'a [Duration],
    /// Ask for a fresh agent process, instead of failing, once the unanswered
    /// prompt retries are exhausted.
    restart_on_exhaustion: bool,
}

impl<P: SessionPeer> PromptLoop<'_, P> {
    fn request(&self, text: impl Into<String>) -> proto::PromptRequest {
        proto::PromptRequest::new(
            proto::SessionId::new(self.session_id.to_string()),
            vec![proto::ContentBlock::Text(proto::TextContent::new(
                text.into(),
            ))],
        )
    }

    /// Session updates the agent has written so far.
    fn received_notifications(&self) -> usize {
        self.replay_tracker.notifications.load(Ordering::Acquire)
    }

    fn agent_alive(&self) -> bool {
        self.agent_pid
            .is_none_or(workspace_utils::process::is_process_alive)
    }

    /// Wait until every received session update has been handled. Returns
    /// false if the execution was cancelled first.
    async fn drain(&self) -> bool {
        tokio::select! {
            _ = self.cancel.cancelled() => false,
            _ = self.client.drain_notifications(self.received_notifications()) => true,
        }
    }

    async fn run(&self, prompt: String) -> PromptOutcome {
        let mut wait_policy = WaitPolicy::default();
        let mut current_req = Some(self.request(prompt));
        let mut silent_turn_retries = 0;
        let mut unanswered_retries = 0;
        let mut pause_before_send = None;
        // Disabled permanently if the agent's log cannot be read.
        let mut session_activity = self.session_activity;
        let mut activity_deadline: Option<tokio::time::Instant> = None;

        while let Some(req) = current_req.take() {
            if self.cancel.is_cancelled() {
                tracing::debug!("ACP executor cancelled, stopping prompt loop");
                break;
            }
            if let Some(pause) = pause_before_send.take() {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    _ = tokio::time::sleep(pause) => {}
                }
            }

            // The protocol resolves responses independently of notification
            // handlers. Drain the preceding turn before resetting its state.
            if !self.drain().await {
                break;
            }
            self.client.reset_turn_message();
            let updates_before = self.received_notifications();
            let resend = req.clone();
            tracing::trace!(?req, "sending ACP prompt request");
            // Send the prompt and await completion to obtain stop_reason
            let prompt_result = tokio::select! {
                _ = self.cancel.cancelled() => {
                    tracing::debug!("ACP executor cancelled during prompt");
                    break;
                }
                result = self.conn.prompt(req) => result,
            };
            if !self.drain().await {
                break;
            }
            // Updates are counted from raw stdout before the response is
            // parsed, so any update sent ahead of it is included here.
            let answered = self.received_notifications() > updates_before;

            let mut turn_ended = false;
            let mut background_wait_abandoned = false;
            match prompt_result {
                Ok(resp) => {
                    turn_ended = resp.stop_reason == proto::StopReason::EndTurn;
                    // Emit done with stop_reason
                    let stop_reason = serde_json::to_string(&resp.stop_reason).unwrap_or_default();
                    let _ = self.log_tx.send(AcpEvent::Done(stop_reason).to_string());
                }
                Err(e) => {
                    tracing::debug!("error {} {e} {:?}", e.code, e.data);
                    if e.code == agent_client_protocol::ErrorCode::INTERNAL_ERROR
                        && e.data
                            .as_ref()
                            .is_some_and(|d| d.as_str() == Some("server shut down unexpectedly"))
                    {
                        tracing::debug!("ACP server killed");
                    } else {
                        let _ = self
                            .log_tx
                            .send(AcpEvent::Error(format!("{e}")).to_string());
                    }
                }
            }

            // Flush any pending user feedback after finish
            let feedback = self
                .client
                .drain_feedback()
                .await
                .join("\n")
                .trim()
                .to_string();
            if !feedback.is_empty() {
                tracing::trace!(?feedback, "sending ACP follow-up feedback");
                unanswered_retries = 0;
                current_req = Some(self.request(feedback));
            }

            if turn_ended && current_req.is_none() && !answered {
                // An empty turn is usually Kimi finishing a turn it started
                // itself. When its session log is readable, wait for that
                // turn instead of sending probes that would only be queued
                // behind it as further hidden turns.
                if let Some(activity) = session_activity
                    && unanswered_retries < self.unanswered_prompt_retry_delays.len()
                {
                    match activity.is_idle().await {
                        Some(false) => {
                            let deadline = *activity_deadline.get_or_insert_with(|| {
                                tokio::time::Instant::now() + SESSION_ACTIVITY_WAIT_TIMEOUT
                            });
                            let remaining =
                                deadline.saturating_duration_since(tokio::time::Instant::now());
                            self.client.record_event(AcpEvent::Notice(
                                "Agent is still finishing a turn it started itself; waiting for it \
                                 to finish."
                                    .into(),
                            ));
                            match activity
                                .wait_until_idle(self.cancel, remaining, || self.agent_alive())
                                .await
                            {
                                IdleWait::Idle => {
                                    unanswered_retries += 1;
                                    self.client.record_event(AcpEvent::Notice(
                                        "Agent finished its own turn; sending the request again."
                                            .into(),
                                    ));
                                    current_req = Some(resend);
                                    continue;
                                }
                                IdleWait::Cancelled => break,
                                IdleWait::TimedOut => {
                                    // Outlasted the wait budget: give up on
                                    // watching and let the restart path run.
                                    unanswered_retries = self.unanswered_prompt_retry_delays.len();
                                }
                                IdleWait::Unavailable => session_activity = None,
                            }
                        }
                        Some(true) => {}
                        None => session_activity = None,
                    }
                }

                if let Some(&pause) = self.unanswered_prompt_retry_delays.get(unanswered_retries) {
                    unanswered_retries += 1;
                    self.client.record_event(AcpEvent::Notice(format!(
                        "Agent ended the turn without responding, likely while finishing a turn of \
                         its own; sending the request again in {}s.",
                        pause.as_secs()
                    )));
                    pause_before_send = Some(pause);
                    current_req = Some(resend);
                    continue;
                }
            }

            if turn_ended
                && current_req.is_none()
                && !answered
                && !self.unanswered_prompt_retry_delays.is_empty()
            {
                if self.restart_on_exhaustion {
                    // Resending to this process keeps failing, while a fresh
                    // process resuming the session recovers. Let the container
                    // start one.
                    // Logged directly, like the terminal error below, so it
                    // is written before the exit signal ends the execution.
                    let _ = self.log_tx.send(
                        AcpEvent::Notice(UNRESPONSIVE_AGENT_RESTART_NOTICE.into()).to_string(),
                    );
                    return PromptOutcome::RestartRequested;
                }
                let _ = self.log_tx.send(AcpEvent::Error(
                    "Agent repeatedly ended without responding; automatic recovery exhausted. Resume the session to continue.".into(),
                ).to_string());
                return PromptOutcome::Failed;
            }
            if answered {
                // Each distinct prompt gets a fresh bounded retry budget.
                unanswered_retries = 0;
            }

            if turn_ended
                && current_req.is_none()
                && let Some(tracker) = self.background_tasks
            {
                let agent_pid = self.agent_pid;
                let live = tracker.live_tasks(|pid| {
                    agent_pid.is_some_and(|agent| {
                        workspace_utils::process::is_live_descendant(pid, agent)
                    })
                });
                match wait_policy.after_turn(live, tracker.take_turn_tool_calls()) {
                    AfterTurn::Finish => {}
                    AfterTurn::Wait(tasks) => {
                        self.client.record_event(AcpEvent::Notice(
                            background_tasks::waiting_notice(&tasks),
                        ));
                        current_req = Some(self.request(background_tasks::wait_prompt(&tasks)));
                    }
                    AfterTurn::GiveUp(tasks) => {
                        background_wait_abandoned = true;
                        self.client.record_event(AcpEvent::Notice(
                            background_tasks::give_up_notice(&tasks),
                        ));
                    }
                }
            }
            // Some agents end immediately after a tool result without
            // reporting the outcome. Give them one bounded recovery turn.
            if turn_ended
                && current_req.is_none()
                && !background_wait_abandoned
                && self.client.turn_had_tools()
                && !self.client.has_final_message()
                && silent_turn_retries < 1
            {
                // The turn may have ended just as Kimi started a notification
                // turn. Wait for it before injecting the recovery prompt, so
                // the prompt is not queued invisibly behind it.
                if let Some(activity) = session_activity
                    && activity.is_idle().await == Some(false)
                {
                    let deadline = *activity_deadline.get_or_insert_with(|| {
                        tokio::time::Instant::now() + SESSION_ACTIVITY_WAIT_TIMEOUT
                    });
                    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                    self.client.record_event(AcpEvent::Notice(
                        "Agent is still finishing a turn it started itself; waiting for it to \
                         finish."
                            .into(),
                    ));
                    match activity
                        .wait_until_idle(self.cancel, remaining, || self.agent_alive())
                        .await
                    {
                        IdleWait::Cancelled => break,
                        IdleWait::Unavailable => session_activity = None,
                        IdleWait::Idle | IdleWait::TimedOut => {}
                    }
                }
                silent_turn_retries += 1;
                self.client.record_event(AcpEvent::Notice(
                    "Agent ended without a final response; requesting completion.".into(),
                ));
                current_req = Some(self.request(SILENT_TURN_RECOVERY_PROMPT));
            }
        }
        PromptOutcome::Completed
    }
}

#[derive(Default)]
struct ReplayProtocolState {
    active: bool,
    response_received: bool,
    replayed: usize,
}

#[derive(Default)]
struct ProtocolReplayTracker {
    state: std::sync::Mutex<ReplayProtocolState>,
    response_received: tokio::sync::Notify,
    notifications: std::sync::atomic::AtomicUsize,
}

impl ProtocolReplayTracker {
    fn start(&self) {
        let mut state = self.state.lock().unwrap();
        state.active = true;
        state.response_received = false;
        state.replayed = 0;
    }

    fn record(&self, line: &str) {
        let Ok(message) = serde_json::from_str::<serde_json::Value>(line) else {
            return;
        };
        let is_response = message.get("id").is_some() && message.get("method").is_none();
        let is_session_update = message.get("method").and_then(|m| m.as_str())
            == Some("session/update")
            && message.get("params").is_some_and(|params| {
                serde_json::from_value::<proto::SessionNotification>(params.clone()).is_ok()
            });

        if is_session_update {
            self.notifications
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        let mut state = self.state.lock().unwrap();
        if !state.active {
            return;
        }
        if is_session_update {
            state.replayed += 1;
        }
        if is_response {
            state.active = false;
            state.response_received = true;
            self.response_received.notify_one();
        }
    }

    fn replayed_after_response(&self) -> Option<usize> {
        let state = self.state.lock().unwrap();
        state.response_received.then_some(state.replayed)
    }

    async fn wait_for_response(&self) -> usize {
        loop {
            if let Some(replayed) = self.replayed_after_response() {
                return replayed;
            }
            self.response_received.notified().await;
        }
    }
}

struct HistoryReplayGuard {
    client: AcpClient,
    tracker: Option<Arc<ProtocolReplayTracker>>,
}

impl HistoryReplayGuard {
    fn start(client: &AcpClient, tracker: Option<Arc<ProtocolReplayTracker>>) -> Self {
        client.set_history_replay(true);
        if let Some(tracker) = &tracker {
            tracker.start();
        }
        Self {
            client: client.clone(),
            tracker,
        }
    }

    async fn finish<T>(self, result: Result<T, acp::Error>) -> Result<T, acp::Error> {
        let expected = match self.tracker {
            Some(tracker) if result.is_ok() => tracker.wait_for_response().await,
            Some(tracker) => tracker.replayed_after_response().unwrap_or(0),
            None => 0,
        };
        self.client.wait_for_replayed_notifications(expected).await;
        self.client.set_history_replay(false);
        result
    }
}

#[allow(clippy::too_many_arguments)]
async fn establish_session(
    conn: &impl SessionPeer,
    session_manager: &SessionManager,
    cwd: &Path,
    existing_session: Option<String>,
    reset_to_message_id: Option<&str>,
    prompt: &str,
    native_resume_supported: bool,
    replay_tracker: Option<Arc<ProtocolReplayTracker>>,
    client: &AcpClient,
) -> Result<SessionSetup, acp::Error> {
    if let Some(existing) = existing_session {
        let checkpoint = reset_to_message_id.unwrap_or(&existing);
        let display_session_id = uuid::Uuid::new_v4().to_string();
        if let Err(e) = session_manager.fork_session(checkpoint, &display_session_id) {
            tracing::warn!("Failed to snapshot ACP session history: {e}");
        }

        let native_session = if native_resume_supported && reset_to_message_id.is_none() {
            match session_manager.native_session_id(&existing) {
                Ok(native_id) => {
                    match session_manager.native_session_is_current(&existing, &native_id) {
                        Ok(true) => Some(native_id),
                        Ok(false) => None,
                        Err(e) => {
                            tracing::warn!("Failed to resolve native ACP session head: {e}");
                            None
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("Failed to resolve native ACP session ID: {e}");
                    None
                }
            }
        } else {
            None
        };

        if let Some(native_id) = native_session {
            let replay = HistoryReplayGuard::start(client, replay_tracker);
            let result = conn
                .load_session(proto::LoadSessionRequest::new(
                    native_id.clone(),
                    cwd.to_path_buf(),
                ))
                .await;

            match replay.finish(result).await {
                Ok(_) => {
                    if let Err(e) =
                        session_manager.set_native_session_id(&display_session_id, &native_id)
                    {
                        tracing::warn!("Failed to save native ACP session mapping: {e}");
                    }
                    return Ok(SessionSetup {
                        acp_session_id: native_id,
                        display_session_id,
                        prompt_to_send: prompt.to_string(),
                    });
                }
                Err(e) => {
                    tracing::warn!(
                        "Failed to load native ACP session {native_id}: {e}; falling back to reconstructed history"
                    );
                }
            }
        }

        let prompt_to_send = session_manager
            .generate_resume_prompt(checkpoint, prompt)
            .unwrap_or_else(|e| {
                tracing::warn!("Failed to reconstruct ACP session history: {e}");
                prompt.to_string()
            });
        let response = conn
            .new_session(proto::NewSessionRequest::new(cwd.to_path_buf()))
            .await?;
        let native_id = response.session_id.0.to_string();
        if let Err(e) = session_manager.set_native_session_id(&display_session_id, &native_id) {
            tracing::warn!("Failed to save native ACP session mapping: {e}");
        }

        return Ok(SessionSetup {
            acp_session_id: native_id,
            display_session_id,
            prompt_to_send,
        });
    }

    let response = conn
        .new_session(proto::NewSessionRequest::new(cwd.to_path_buf()))
        .await?;
    let session_id = response.session_id.0.to_string();
    Ok(SessionSetup {
        acp_session_id: session_id.clone(),
        display_session_id: session_id,
        prompt_to_send: prompt.to_string(),
    })
}

fn report_startup_failure(
    log_tx: &mpsc::UnboundedSender<String>,
    exit_signal: &ExitSignal,
    operation: &str,
    error: &acp::Error,
) {
    let message = format!("Failed to {operation}: {error}");
    error!("{message}");
    let _ = log_tx.send(AcpEvent::Error(message).to_string());
    if let Some(tx) = take_exit_signal(exit_signal) {
        let _ = tx.send(ExecutorExitResult::Failure);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::executors::acp::peer::SessionPeer;

    #[derive(Default)]
    struct FakeAgent {
        new_session_requests: Mutex<Vec<proto::NewSessionRequest>>,
        load_session_requests: Mutex<Vec<proto::LoadSessionRequest>>,
        fail_load: bool,
    }

    impl SessionPeer for FakeAgent {
        async fn new_session(
            &self,
            args: proto::NewSessionRequest,
        ) -> Result<proto::NewSessionResponse, acp::Error> {
            self.new_session_requests.lock().unwrap().push(args);
            Ok(proto::NewSessionResponse::new("fallback-native-id"))
        }

        async fn load_session(
            &self,
            args: proto::LoadSessionRequest,
        ) -> Result<proto::LoadSessionResponse, acp::Error> {
            self.load_session_requests.lock().unwrap().push(args);
            if self.fail_load {
                Err(acp::Error::invalid_request())
            } else {
                Ok(proto::LoadSessionResponse::new())
            }
        }

        async fn prompt(
            &self,
            _args: proto::PromptRequest,
        ) -> Result<proto::PromptResponse, acp::Error> {
            Ok(proto::PromptResponse::new(proto::StopReason::EndTurn))
        }
    }

    struct TestManager {
        dir: PathBuf,
        manager: SessionManager,
    }

    impl TestManager {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "vibe-kanban-acp-harness-test-{}",
                uuid::Uuid::new_v4()
            ));
            let manager = SessionManager::with_base_dir(dir.clone()).unwrap();
            Self { dir, manager }
        }

        fn add_history(&self, session_id: &str) {
            self.manager
                .append_raw_line(
                    session_id,
                    &AcpEvent::User("earlier request".into()).to_string(),
                )
                .unwrap();
            self.manager
                .append_raw_line(
                    session_id,
                    &AcpEvent::Message(proto::ContentBlock::Text(proto::TextContent::new(
                        "earlier response",
                    )))
                    .to_string(),
                )
                .unwrap();
        }
    }

    impl Drop for TestManager {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn client() -> AcpClient {
        let (event_tx, _event_rx) = mpsc::unbounded_channel();
        AcpClient::new(event_tx, None, CancellationToken::new())
    }

    /// Drive a real v1 client connection over an in-memory duplex, so tests
    /// exercise the same dispatch path the agent traffic takes.
    async fn connect_test_peer(
        client: AcpClient,
        outgoing: impl futures::io::AsyncWrite + Send + 'static,
        incoming: impl futures::io::AsyncRead + Send + 'static,
    ) -> (AcpPeer, tokio::task::JoinHandle<()>) {
        let (peer_tx, peer_rx) = tokio::sync::oneshot::channel();
        let notification_client = client.clone();
        let request_client = client.clone();
        let handle = tokio::task::spawn_local(async move {
            let _ = acp::Client
                .v1()
                .name("vibe-kanban-test")
                .on_receive_notification(
                    async move |notification: proto::SessionNotification, _cx| {
                        notification_client.handle_session_notification(notification)
                    },
                    agent_client_protocol::on_receive_notification!(),
                )
                .on_receive_request(
                    async move |request: proto::RequestPermissionRequest, responder, cx| {
                        let client = request_client.clone();
                        cx.spawn(async move {
                            match client.request_permission(request).await {
                                Ok(response) => responder.respond(response),
                                Err(e) => responder.respond_with_error(e),
                            }
                        })?;
                        Ok(())
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_with(
                    acp::ByteStreams::new(outgoing, incoming),
                    async move |connection: acp::v1::ConnectionTo<acp::Agent>| {
                        let _ = peer_tx.send(AcpPeer::new(connection));
                        std::future::pending::<()>().await;
                        Ok(())
                    },
                )
                .await;
        });
        let peer = peer_rx.await.expect("test connection should start");
        (peer, handle)
    }

    async fn establish(
        agent: &FakeAgent,
        manager: &SessionManager,
        native_resume_supported: bool,
    ) -> SessionSetup {
        establish_from(agent, manager, "previous", None, native_resume_supported).await
    }

    async fn establish_from(
        agent: &FakeAgent,
        manager: &SessionManager,
        existing: &str,
        reset_to_message_id: Option<&str>,
        native_resume_supported: bool,
    ) -> SessionSetup {
        establish_session(
            agent,
            manager,
            Path::new("/tmp/workspace"),
            Some(existing.to_string()),
            reset_to_message_id,
            "continue",
            native_resume_supported,
            None,
            &client(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn native_resume_loads_existing_session_without_reconstructed_history() {
        let agent = FakeAgent::default();
        let test = TestManager::new();
        test.add_history("previous");
        let original = test.manager.read_session_raw("previous").unwrap();

        let setup = establish(&agent, &test.manager, true).await;

        assert_eq!(setup.acp_session_id, "previous");
        assert_ne!(setup.display_session_id, "previous");
        assert_eq!(setup.prompt_to_send, "continue");
        assert!(agent.new_session_requests.lock().unwrap().is_empty());
        let loads = agent.load_session_requests.lock().unwrap();
        assert_eq!(loads.len(), 1);
        assert_eq!(loads[0].session_id.0.as_ref(), "previous");
        assert_eq!(loads[0].cwd, Path::new("/tmp/workspace"));
        assert_eq!(test.manager.read_session_raw("previous").unwrap(), original);
        assert_eq!(
            test.manager
                .read_session_raw(&setup.display_session_id)
                .unwrap(),
            original
        );
        assert_eq!(
            test.manager
                .native_session_id(&setup.display_session_id)
                .unwrap(),
            "previous"
        );
    }

    #[tokio::test]
    async fn fallback_sends_history_once_and_preserves_native_session_id() {
        let agent = FakeAgent::default();
        let test = TestManager::new();
        test.add_history("previous");

        let setup = establish(&agent, &test.manager, false).await;

        assert_eq!(setup.acp_session_id, "fallback-native-id");
        assert_ne!(setup.display_session_id, "fallback-native-id");
        assert_eq!(setup.prompt_to_send.matches("earlier request").count(), 1);
        assert_eq!(setup.prompt_to_send.matches("earlier response").count(), 1);
        assert_eq!(
            setup
                .prompt_to_send
                .matches("=== CURRENT REQUEST ===")
                .count(),
            1
        );
        assert!(agent.load_session_requests.lock().unwrap().is_empty());
        let requests = agent.new_session_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].meta.is_none());
        let copied = test
            .manager
            .read_resume_history(&setup.display_session_id)
            .unwrap();
        assert!(copied.contains("earlier request"));
        assert!(copied.contains("earlier response"));
        assert_eq!(
            test.manager
                .native_session_id(&setup.display_session_id)
                .unwrap(),
            "fallback-native-id"
        );
    }

    #[tokio::test]
    async fn failed_native_load_uses_single_history_fallback() {
        let agent = FakeAgent {
            fail_load: true,
            ..Default::default()
        };
        let test = TestManager::new();
        test.add_history("previous");

        let setup = establish(&agent, &test.manager, true).await;

        assert_ne!(setup.display_session_id, "fallback-native-id");
        assert_eq!(setup.prompt_to_send.matches("earlier request").count(), 1);
        assert_eq!(agent.load_session_requests.lock().unwrap().len(), 1);
        let requests = agent.new_session_requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].meta.is_none());
    }

    #[tokio::test]
    async fn retry_reconstructs_from_checkpoint_instead_of_native_history() {
        let agent = FakeAgent::default();
        let test = TestManager::new();
        test.add_history("previous");

        let setup = establish_from(&agent, &test.manager, "previous", Some("previous"), true).await;

        assert_eq!(setup.acp_session_id, "fallback-native-id");
        assert_ne!(setup.display_session_id, "previous");
        assert_eq!(setup.prompt_to_send.matches("earlier request").count(), 1);
        assert_eq!(setup.prompt_to_send.matches("earlier response").count(), 1);
        assert!(
            setup
                .prompt_to_send
                .contains("=== CURRENT REQUEST ===\ncontinue")
        );
        assert!(agent.load_session_requests.lock().unwrap().is_empty());
        assert_eq!(agent.new_session_requests.lock().unwrap().len(), 1);
        assert_eq!(
            test.manager
                .native_session_id(&setup.display_session_id)
                .unwrap(),
            "fallback-native-id"
        );
    }

    #[tokio::test]
    async fn older_checkpoint_after_standalone_reset_skips_native_resume() {
        let agent = FakeAgent::default();
        let test = TestManager::new();
        test.add_history("retained");
        test.add_history("latest");
        test.manager
            .set_native_session_id("retained", "native")
            .unwrap();
        test.manager
            .set_native_session_id("latest", "native")
            .unwrap();

        let setup = establish_from(&agent, &test.manager, "retained", None, true).await;

        assert_eq!(setup.acp_session_id, "fallback-native-id");
        assert!(setup.prompt_to_send.contains("=== CURRENT REQUEST ==="));
        assert!(agent.load_session_requests.lock().unwrap().is_empty());
        assert_eq!(agent.new_session_requests.lock().unwrap().len(), 1);
    }

    #[test]
    fn replay_tracker_ignores_notifications_acp_rejects() {
        let tracker = ProtocolReplayTracker::default();
        tracker.start();
        tracker.record(
            r#"{"method":"session/update","params":{"sessionId":"previous","update":{"sessionUpdate":"agentMessageChunk","content":{"type":"text","text":"invalid"}}}}"#,
        );
        tracker.record(
            r#"{"method":"session/update","params":{"sessionId":"previous","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"valid"}}}}"#,
        );
        tracker.record(r#"{"id":0,"result":null}"#);

        assert_eq!(tracker.replayed_after_response(), Some(1));
    }

    #[tokio::test]
    async fn native_resume_drains_queued_history_before_live_notifications() {
        use tokio::io::{AsyncBufReadExt, BufReader};

        tokio::task::LocalSet::new()
            .run_until(async {
                let (event_tx, mut event_rx) = mpsc::unbounded_channel();
                let client = AcpClient::new(event_tx, None, CancellationToken::new());
                let tracker = Arc::new(ProtocolReplayTracker::default());
                let agent_tracker = tracker.clone();
                let (client_stream, agent_stream) = tokio::io::duplex(4096);
                let (client_read, client_write) = tokio::io::split(client_stream);
                let (conn, io_handle) = connect_test_peer(
                    client.clone(),
                    client_write.compat_write(),
                    client_read.compat(),
                )
                .await;
                let agent_handle = tokio::task::spawn_local(async move {
                    let mut agent_stream = BufReader::new(agent_stream);
                    let mut request = String::new();
                    agent_stream.read_line(&mut request).await.unwrap();
                    let request: serde_json::Value = serde_json::from_str(&request).unwrap();
                    let mut payload = (0..100)
                        .map(|index| {
                            serde_json::json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": "previous",
                                    "update": {
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": format!("old {index}") }
                                    }
                                }
                            })
                            .to_string()
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    let response = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": null
                    });
                    payload.push_str(&format!("\n{response}\n"));
                    for line in payload.lines() {
                        agent_tracker.record(line);
                    }
                    agent_stream
                        .get_mut()
                        .write_all(payload.as_bytes())
                        .await
                        .unwrap();
                });

                let replay = HistoryReplayGuard::start(&client, Some(tracker));
                let result = conn
                    .load_session(proto::LoadSessionRequest::new(
                        "previous",
                        Path::new("/tmp/workspace"),
                    ))
                    .await;
                tokio::time::timeout(std::time::Duration::from_secs(10), replay.finish(result))
                    .await
                    .expect("replay drain timed out")
                    .unwrap();

                assert!(event_rx.try_recv().is_err());
                client
                    .handle_session_notification(proto::SessionNotification::new(
                        "previous",
                        proto::SessionUpdate::AgentMessageChunk(proto::ContentChunk::new(
                            proto::ContentBlock::Text(proto::TextContent::new("new")),
                        )),
                    ))
                    .unwrap();
                assert!(matches!(
                    event_rx.recv().await,
                    Some(AcpEvent::Message(proto::ContentBlock::Text(content))) if content.text == "new"
                ));

                drop(conn);
                agent_handle.abort();
                io_handle.abort();
            })
            .await;
    }

    #[tokio::test]
    async fn prompt_drains_final_message_batched_with_response() {
        use tokio::io::{AsyncBufReadExt, BufReader};

        tokio::task::LocalSet::new()
            .run_until(async {
                let (event_tx, mut event_rx) = mpsc::unbounded_channel();
                let client = AcpClient::new(event_tx, None, CancellationToken::new());
                let tracker = Arc::new(ProtocolReplayTracker::default());
                let agent_tracker = tracker.clone();
                let (client_stream, agent_stream) = tokio::io::duplex(4096);
                let (client_read, client_write) = tokio::io::split(client_stream);
                let (conn, io_handle) = connect_test_peer(
                    client.clone(),
                    client_write.compat_write(),
                    client_read.compat(),
                )
                .await;
                let agent_handle = tokio::task::spawn_local(async move {
                    let mut agent_stream = BufReader::new(agent_stream);
                    let mut request = String::new();
                    agent_stream.read_line(&mut request).await.unwrap();
                    let request: serde_json::Value = serde_json::from_str(&request).unwrap();
                    let mut payload = (0..100)
                        .map(|index| {
                            serde_json::json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": "previous",
                                    "update": {
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": format!("old {index}") }
                                    }
                                }
                            })
                            .to_string()
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    let response = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": request["id"],
                        "result": {"stopReason": "end_turn"}
                    });
                    payload.push_str(&format!("\n{response}\n"));
                    for line in payload.lines() {
                        agent_tracker.record(line);
                    }
                    agent_stream
                        .get_mut()
                        .write_all(payload.as_bytes())
                        .await
                        .unwrap();
                });

                client.reset_turn_message();
                conn.prompt(proto::PromptRequest::new(
                    "previous",
                    vec![proto::ContentBlock::Text(proto::TextContent::new("work"))],
                )).await.unwrap();
                tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    client.drain_notifications(tracker.notifications.load(std::sync::atomic::Ordering::Acquire)),
                ).await.expect("notification drain timed out");
                assert!(client.has_final_message(), "completed response must suppress recovery");
                assert!(event_rx.try_recv().is_ok());

                drop(conn);
                agent_handle.abort();
                io_handle.abort();
            })
            .await;
    }

    const UNANSWERED_NOTICE: &str = "without responding";
    const SILENT_NOTICE: &str = "without a final response";
    const USER_PROMPT: &str = "analyze the file";

    fn tool_call(id: &str, title: &str) -> serde_json::Value {
        serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": id, "title": title})
    }

    fn tool_completed(id: &str, text: &str) -> serde_json::Value {
        serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": id,
            "status": "completed",
            "content": [{"type": "content", "content": {"type": "text", "text": text}}],
        })
    }

    fn agent_message(text: &str) -> serde_json::Value {
        serde_json::json!({
            "sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": text},
        })
    }

    /// The turn from the real failure: the agent stops a background task and
    /// ends the turn without reporting anything.
    fn task_stop_turn() -> Vec<serde_json::Value> {
        vec![
            tool_call("0:tool_9", "TaskStop"),
            tool_completed("0:tool_9", "task_id: bash-1\nstatus: killed"),
        ]
    }

    #[derive(Debug)]
    struct ScriptedRun {
        prompts: Vec<String>,
        notices: Vec<String>,
        /// Notices and errors the loop logged directly, in order.
        logged: Vec<AcpEvent>,
        dones: usize,
        succeeded: bool,
        outcome: PromptOutcome,
    }

    /// Run the prompt loop against an agent that answers the n-th prompt with
    /// the n-th list of session updates followed by `end_turn`, and answers
    /// prompts beyond the script with a bare `end_turn`, like Kimi does for a
    /// prompt that collides with its automatic notification turn.
    async fn run_scripted(
        turns: Vec<Vec<serde_json::Value>>,
        retry_delays: &[Duration],
        cancel_when_unanswered: bool,
    ) -> ScriptedRun {
        run_scripted_with(
            turns,
            retry_delays,
            cancel_when_unanswered,
            USER_PROMPT,
            false,
        )
        .await
    }

    async fn run_scripted_with(
        turns: Vec<Vec<serde_json::Value>>,
        retry_delays: &[Duration],
        cancel_when_unanswered: bool,
        prompt: &str,
        restart_on_exhaustion: bool,
    ) -> ScriptedRun {
        let mut turns = turns.into_iter();
        run_agent(
            retry_delays,
            cancel_when_unanswered,
            prompt,
            restart_on_exhaustion,
            None,
            Duration::from_secs(10),
            move |_| turns.next().unwrap_or_default(),
        )
        .await
    }

    /// Run the prompt loop against a fake agent whose response is chosen by
    /// `respond`, keyed by the zero-based prompt index.
    async fn run_agent(
        retry_delays: &[Duration],
        cancel_when_unanswered: bool,
        prompt: &str,
        restart_on_exhaustion: bool,
        session_activity: Option<&SessionActivity>,
        timeout: Duration,
        mut respond: impl FnMut(usize) -> Vec<serde_json::Value> + 'static,
    ) -> ScriptedRun {
        let prompt = prompt.to_string();
        use std::{cell::RefCell, rc::Rc};

        use tokio::io::{AsyncBufReadExt, BufReader};

        tokio::task::LocalSet::new()
            .run_until(async move {
                let cancel = CancellationToken::new();
                let (event_tx, mut event_rx) = mpsc::unbounded_channel();
                let client = AcpClient::new(event_tx, None, cancel.clone());
                let tracker = Arc::new(ProtocolReplayTracker::default());
                let (client_stream, agent_stream) = tokio::io::duplex(64 * 1024);
                let (client_read, client_write) = tokio::io::split(client_stream);
                let (conn, io_handle) = connect_test_peer(
                    client.clone(),
                    client_write.compat_write(),
                    client_read.compat(),
                )
                .await;

                let prompts = Rc::new(RefCell::new(Vec::new()));
                let agent_prompts = prompts.clone();
                let agent_tracker = tracker.clone();
                let agent_handle = tokio::task::spawn_local(async move {
                    let (read, mut write) = tokio::io::split(agent_stream);
                    let mut lines = BufReader::new(read).lines();
                    let mut prompt_index = 0usize;
                    while let Ok(Some(line)) = lines.next_line().await {
                        let request: serde_json::Value = serde_json::from_str(&line).unwrap();
                        if request["method"] != "session/prompt" {
                            continue;
                        }
                        agent_prompts.borrow_mut().push(
                            request["params"]["prompt"][0]["text"]
                                .as_str()
                                .unwrap()
                                .to_string(),
                        );
                        let updates = respond(prompt_index);
                        prompt_index += 1;
                        let mut payload = String::new();
                        for update in updates {
                            let notification = serde_json::json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {"sessionId": "s1", "update": update},
                            });
                            payload.push_str(&format!("{notification}\n"));
                        }
                        let response = serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": request["id"],
                            "result": {"stopReason": "end_turn"},
                        });
                        payload.push_str(&format!("{response}\n"));
                        // Mirror the stdout reader, which counts updates
                        // before forwarding them.
                        for line in payload.lines() {
                            agent_tracker.record(line);
                        }
                        write.write_all(payload.as_bytes()).await.unwrap();
                    }
                });

                let notices = Rc::new(RefCell::new(Vec::new()));
                let collected_notices = notices.clone();
                let cancel_on_notice = cancel.clone();
                let events_handle = tokio::task::spawn_local(async move {
                    while let Some(event) = event_rx.recv().await {
                        match event {
                            AcpEvent::Notice(notice) => {
                                if cancel_when_unanswered && notice.contains(UNANSWERED_NOTICE) {
                                    cancel_on_notice.cancel();
                                }
                                collected_notices.borrow_mut().push(notice);
                            }
                            // The loop logs Done elsewhere; this is the sentinel below.
                            AcpEvent::Done(_) => break,
                            _ => {}
                        }
                    }
                });

                let (log_tx, mut log_rx) = mpsc::unbounded_channel();
                let prompt_loop = PromptLoop {
                    conn: &conn,
                    client: &client,
                    replay_tracker: &tracker,
                    log_tx: &log_tx,
                    cancel: &cancel,
                    session_id: "s1",
                    background_tasks: None,
                    session_activity,
                    agent_pid: None,
                    unanswered_prompt_retry_delays: retry_delays,
                    restart_on_exhaustion,
                };
                let outcome = tokio::time::timeout(timeout, prompt_loop.run(prompt))
                    .await
                    .expect("prompt loop did not finish");

                // Events arrive in order, so every notice is collected once
                // the collector reaches this sentinel.
                client.record_event(AcpEvent::Done(String::new()));
                events_handle.await.unwrap();
                drop(conn);
                agent_handle.abort();
                io_handle.abort();

                let mut dones = 0;
                let mut logged = Vec::new();
                while let Ok(line) = log_rx.try_recv() {
                    match line.parse::<AcpEvent>() {
                        Ok(AcpEvent::Done(_)) => dones += 1,
                        Ok(event @ (AcpEvent::Notice(_) | AcpEvent::Error(_))) => {
                            logged.push(event)
                        }
                        _ => {}
                    }
                }
                ScriptedRun {
                    prompts: prompts.borrow().clone(),
                    notices: notices.borrow().clone(),
                    logged,
                    dones,
                    succeeded: outcome != PromptOutcome::Failed,
                    outcome,
                }
            })
            .await
    }

    /// Fake Kimi: after the first turn ends, an automatic notification turn
    /// runs for `notify_for`. Prompts sent while it runs are settled at once
    /// with an empty `end_turn`, exactly like a prompt queued behind Kimi's
    /// hidden notification turn, and each of them later runs as another
    /// full invisible turn of `queued_turn_for`, so they extend the busy
    /// window. Runs must be on a paused clock so the schedule is exercised
    /// without real waiting.
    async fn run_busy_agent(
        retry_delays: &[Duration],
        notify_for: Duration,
        queued_turn_for: Duration,
        restart_on_exhaustion: bool,
    ) -> ScriptedRun {
        let mut first = true;
        let mut busy_until = tokio::time::Instant::now();
        run_agent(
            retry_delays,
            false,
            USER_PROMPT,
            restart_on_exhaustion,
            None,
            Duration::from_secs(3600),
            move |_| {
                let now = tokio::time::Instant::now();
                if first {
                    first = false;
                    busy_until = now + notify_for;
                    task_stop_turn()
                } else if now < busy_until {
                    busy_until += queued_turn_for;
                    vec![]
                } else {
                    vec![agent_message("Stopped the task; the analysis is complete.")]
                }
            },
        )
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn old_short_retries_fail_during_kimis_automatic_turn() {
        // The pre-fix schedule, 2 s and 5 s. The notification turn runs for
        // 180 s and every queued prompt behind it adds a 60 s turn, so both
        // retries land inside the busy window and the process is declared
        // unresponsive: the failure this change fixes.
        let start = tokio::time::Instant::now();
        let run = run_busy_agent(
            &[Duration::from_secs(2), Duration::from_secs(5)],
            Duration::from_secs(180),
            Duration::from_secs(60),
            false,
        )
        .await;

        assert_eq!(run.outcome, PromptOutcome::Failed);
        assert!(
            start.elapsed() >= Duration::from_secs(7),
            "retries must use the configured pauses, elapsed {:?}",
            start.elapsed()
        );
        assert_eq!(run.prompts.len(), 4, "{:?}", run.prompts);
        assert_eq!(
            run.notices
                .iter()
                .filter(|notice| notice.contains(UNANSWERED_NOTICE))
                .count(),
            2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shipped_retry_schedule_recovers_from_kimis_automatic_turn() {
        // The same 180 s notification turn plus the 60 s turns queued behind
        // it: the 30 s and 150 s retries still collide, and the 570 s retry
        // lands after the queue drains and is answered.
        let start = tokio::time::Instant::now();
        let run = run_busy_agent(
            &UNANSWERED_PROMPT_RETRY_DELAYS,
            Duration::from_secs(180),
            Duration::from_secs(60),
            false,
        )
        .await;

        assert_eq!(run.outcome, PromptOutcome::Completed);
        assert!(
            start.elapsed() >= Duration::from_secs(570),
            "retries must use the configured pauses, elapsed {:?}",
            start.elapsed()
        );
        assert_eq!(run.prompts.len(), 5, "{:?}", run.prompts);
        assert_eq!(
            run.notices
                .iter()
                .filter(|notice| notice.contains(UNANSWERED_NOTICE))
                .count(),
            3
        );
        assert_eq!(run.dones, 5);
    }

    /// Create a Kimi session whose hidden turn stays open for `busy_for`.
    async fn watched_hidden_turn(busy_for: Duration) -> (tempfile::TempDir, SessionActivity) {
        use std::io::Write;

        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("kimi-home");
        let cwd = temp.path().join("worktree");
        let session_id = "session_watch";
        let wire = home
            .join("sessions")
            .join("wd_watch_1")
            .join(session_id)
            .join("agents/main/wire.jsonl");
        std::fs::create_dir_all(wire.parent().unwrap()).unwrap();
        let state = wire.parent().unwrap().parent().unwrap().parent().unwrap();
        std::fs::write(
            state.join("state.json"),
            serde_json::json!({ "cwd": cwd.to_string_lossy() }).to_string(),
        )
        .unwrap();
        let activity = SessionActivity::new(&home, session_id, &cwd);

        let start_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            + 1_000;
        std::fs::write(
            &wire,
            serde_json::json!({"type": "turn.prompt", "turnId": 1, "time": start_ms}).to_string()
                + "\n",
        )
        .unwrap();
        let writer = wire.clone();
        tokio::spawn(async move {
            tokio::time::sleep(busy_for).await;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(writer)
                .unwrap();
            file.write_all(
                (serde_json::json!({"type": "turn.ended", "turnId": 1, "time": start_ms})
                    .to_string()
                    + "\n")
                    .as_bytes(),
            )
            .unwrap();
        });
        (temp, activity)
    }

    #[tokio::test(start_paused = true)]
    async fn watcher_waits_for_kimis_hidden_turn_instead_of_probing() {
        let (_temp, activity) = watched_hidden_turn(Duration::from_secs(6)).await;
        let started = tokio::time::Instant::now();
        let run = run_agent(
            // Timed retries must not be used while the log is watchable.
            &[Duration::from_millis(10); 3],
            false,
            USER_PROMPT,
            false,
            Some(&activity),
            Duration::from_secs(120),
            |index| {
                if index == 0 {
                    // The prompt collided with the hidden turn.
                    vec![]
                } else {
                    vec![agent_message("Done")]
                }
            },
        )
        .await;

        assert_eq!(run.outcome, PromptOutcome::Completed);
        assert_eq!(run.prompts, [USER_PROMPT, USER_PROMPT]);
        assert!(
            started.elapsed() >= Duration::from_secs(6),
            "must wait for the hidden turn, elapsed {:?}",
            started.elapsed()
        );
        assert!(
            run.notices
                .iter()
                .any(|notice| notice.contains("waiting for it to finish")),
            "{:?}",
            run.notices
        );
        assert!(
            run.notices
                .iter()
                .any(|notice| notice.contains("finished its own turn")),
            "{:?}",
            run.notices
        );
        assert!(
            !run.notices
                .iter()
                .any(|notice| notice.contains("sending the request again in")),
            "the timed fallback must not run: {:?}",
            run.notices
        );
    }

    #[tokio::test(start_paused = true)]
    async fn watcher_waits_before_the_silent_recovery_prompt() {
        let (_temp, activity) = watched_hidden_turn(Duration::from_secs(6)).await;
        let started = tokio::time::Instant::now();
        let run = run_agent(
            &[Duration::from_millis(10); 3],
            false,
            USER_PROMPT,
            false,
            Some(&activity),
            Duration::from_secs(120),
            |index| {
                if index == 0 {
                    task_stop_turn()
                } else {
                    vec![agent_message("Stopped the task; the analysis is complete.")]
                }
            },
        )
        .await;

        assert_eq!(run.outcome, PromptOutcome::Completed);
        assert_eq!(run.prompts, [USER_PROMPT, SILENT_TURN_RECOVERY_PROMPT]);
        assert!(
            started.elapsed() >= Duration::from_secs(6),
            "must wait for the hidden turn, elapsed {:?}",
            started.elapsed()
        );
        assert!(
            run.notices
                .iter()
                .any(|notice| notice.contains("waiting for it to finish")),
            "{:?}",
            run.notices
        );
        assert!(
            run.notices
                .iter()
                .any(|notice| notice.contains(SILENT_NOTICE))
        );
        assert!(
            !run.notices
                .iter()
                .any(|notice| notice.contains("sending the request again in")),
            "the timed fallback must not run: {:?}",
            run.notices
        );
        assert_eq!(run.dones, 2);
    }

    #[tokio::test]
    async fn resends_recovery_prompt_answered_by_kimi_automatic_turn() {
        let quick = [Duration::from_millis(10); 2];
        let run = run_scripted(
            vec![
                task_stop_turn(),
                // The recovery prompt collides with the automatic
                // notification turn and comes back empty.
                vec![],
                vec![agent_message("Stopped the task; the analysis is complete.")],
            ],
            &quick,
            false,
        )
        .await;

        assert_eq!(
            run.prompts,
            [
                USER_PROMPT,
                SILENT_TURN_RECOVERY_PROMPT,
                SILENT_TURN_RECOVERY_PROMPT,
            ]
        );
        assert!(run.succeeded);
        assert_eq!(run.dones, 3);
        assert_eq!(run.notices.len(), 2, "{:?}", run.notices);
        assert!(run.notices[0].contains(SILENT_NOTICE));
        assert!(run.notices[1].contains(UNANSWERED_NOTICE));
    }

    #[tokio::test]
    async fn keeps_probing_while_kimis_automatic_turn_runs_long() {
        // A notification turn is a full agent turn, so every retry can land
        // inside it. The loop must spend the whole schedule instead of
        // restarting the process after the first two collisions; this case
        // fails if the budget shrinks back to two pauses.
        let quick = [Duration::from_millis(10); 3];
        let run = run_scripted(
            vec![
                task_stop_turn(),
                vec![],
                vec![],
                vec![],
                vec![agent_message("Stopped the task; the analysis is complete.")],
            ],
            &quick,
            false,
        )
        .await;

        assert_eq!(
            run.prompts,
            [
                USER_PROMPT,
                SILENT_TURN_RECOVERY_PROMPT,
                SILENT_TURN_RECOVERY_PROMPT,
                SILENT_TURN_RECOVERY_PROMPT,
                SILENT_TURN_RECOVERY_PROMPT,
            ]
        );
        assert!(run.succeeded);
        assert_eq!(run.dones, 5);
        assert_eq!(
            run.notices
                .iter()
                .filter(|notice| notice.contains(UNANSWERED_NOTICE))
                .count(),
            3
        );
        assert_eq!(run.outcome, PromptOutcome::Completed);
    }

    #[tokio::test]
    async fn final_reply_after_tools_ends_without_extra_turns() {
        let quick = [Duration::from_millis(10); 2];
        let mut turn = task_stop_turn();
        turn.push(agent_message("Stopped the task; the analysis is complete."));
        let run = run_scripted(vec![turn], &quick, false).await;

        assert_eq!(run.prompts, [USER_PROMPT]);
        assert_eq!(run.dones, 1);
        assert!(run.notices.is_empty(), "{:?}", run.notices);
    }

    #[tokio::test]
    async fn plain_reply_without_tools_ends_without_extra_turns() {
        let quick = [Duration::from_millis(10); 2];
        let run = run_scripted(vec![vec![agent_message("Hello")]], &quick, false).await;

        assert_eq!(run.prompts, [USER_PROMPT]);
        assert!(run.notices.is_empty(), "{:?}", run.notices);
    }

    #[tokio::test]
    async fn unanswered_prompt_retries_are_bounded() {
        let quick = [Duration::from_millis(10); 2];
        let run = run_scripted(vec![task_stop_turn()], &quick, false).await;

        // One recovery prompt, then one resend per configured delay.
        assert_eq!(run.prompts.len(), 2 + quick.len(), "{:?}", run.prompts);
        assert_eq!(run.dones, run.prompts.len());
        assert_eq!(
            run.notices
                .iter()
                .filter(|notice| notice.contains(UNANSWERED_NOTICE))
                .count(),
            quick.len()
        );
        assert!(!run.succeeded, "exhaustion must fail the execution");
        assert_eq!(UNANSWERED_PROMPT_RETRY_DELAYS.len(), 3);
        // Kimi's automatic turn is a full turn, so every pause must outlast a
        // couple of LLM steps; short pauses land inside that turn again.
        assert!(UNANSWERED_PROMPT_RETRY_DELAYS[0] >= Duration::from_secs(30));
        // The last probe must also leave room for the invisible turns the
        // earlier probes queued (see the paused-clock test above).
        assert!(
            UNANSWERED_PROMPT_RETRY_DELAYS.iter().sum::<Duration>() >= Duration::from_secs(570)
        );
    }

    #[tokio::test]
    async fn answered_prompt_resets_unanswered_retry_budget() {
        let quick = [Duration::from_millis(1); 2];
        let run = run_scripted(
            vec![
                vec![],
                vec![],
                task_stop_turn(),
                vec![],
                vec![],
                vec![agent_message("Done")],
            ],
            &quick,
            false,
        )
        .await;
        assert!(run.succeeded);
        assert_eq!(run.prompts.len(), 6);
        assert_eq!(
            run.notices
                .iter()
                .filter(|notice| notice.contains(UNANSWERED_NOTICE))
                .count(),
            4
        );
    }

    #[tokio::test]
    async fn agents_without_retry_keep_previous_behavior() {
        let run = run_scripted(
            vec![
                task_stop_turn(),
                vec![],
                vec![agent_message("never requested")],
            ],
            &[],
            false,
        )
        .await;

        assert_eq!(run.prompts, [USER_PROMPT, SILENT_TURN_RECOVERY_PROMPT]);
        assert_eq!(run.dones, 2);
        assert!(
            run.notices
                .iter()
                .all(|notice| !notice.contains(UNANSWERED_NOTICE))
        );
    }

    #[tokio::test]
    async fn cancellation_interrupts_retry_pause() {
        // The pause would outlast the test timeout if cancellation were ignored.
        let long = [Duration::from_secs(3600)];
        let run = run_scripted(vec![task_stop_turn()], &long, true).await;

        assert_eq!(run.prompts, [USER_PROMPT, SILENT_TURN_RECOVERY_PROMPT]);
    }

    fn logged_errors(run: &ScriptedRun) -> Vec<&str> {
        run.logged
            .iter()
            .filter_map(|event| match event {
                AcpEvent::Error(message) => Some(message.as_str()),
                _ => None,
            })
            .collect()
    }

    fn logged_notices(run: &ScriptedRun) -> Vec<&str> {
        run.logged
            .iter()
            .filter_map(|event| match event {
                AcpEvent::Notice(message) => Some(message.as_str()),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn exhausted_unanswered_retries_request_process_restart() {
        let quick = [Duration::from_millis(1); 2];
        let run = run_scripted_with(vec![task_stop_turn()], &quick, false, USER_PROMPT, true).await;

        assert_eq!(run.outcome, PromptOutcome::RestartRequested);
        assert_eq!(
            run.outcome.exit_result("display-session"),
            ExecutorExitResult::RestartRequested {
                session_id: "display-session".into()
            }
        );
        // Same-process retries still run first and stay bounded.
        assert_eq!(run.prompts.len(), 2 + quick.len(), "{:?}", run.prompts);
        assert_eq!(
            logged_notices(&run),
            [UNRESPONSIVE_AGENT_RESTART_NOTICE],
            "{:?}",
            run.logged
        );
        assert!(logged_errors(&run).is_empty(), "{:?}", run.logged);
    }

    #[tokio::test]
    async fn restart_process_resolves_with_diagnostic_prompt_only() {
        let quick = [Duration::from_millis(1); 2];
        let restart_prompt = format!("{UNRESPONSIVE_AGENT_RESTART_PROMPT}\n\nprofile suffix");
        let run = run_scripted_with(
            vec![vec![agent_message(
                "The analysis was already written; nothing left to do.",
            )]],
            &quick,
            false,
            &restart_prompt,
            restart_on_exhaustion(true, &restart_prompt),
        )
        .await;

        assert_eq!(run.outcome, PromptOutcome::Completed);
        assert_eq!(run.prompts, [restart_prompt]);
        assert!(run.logged.is_empty(), "{:?}", run.logged);
    }

    #[tokio::test]
    async fn unanswered_restart_process_fails_without_another_restart() {
        let quick = [Duration::from_millis(1); 2];
        let restart_prompt = UNRESPONSIVE_AGENT_RESTART_PROMPT.to_string();
        let run = run_scripted_with(
            vec![],
            &quick,
            false,
            &restart_prompt,
            restart_on_exhaustion(true, &restart_prompt),
        )
        .await;

        assert_eq!(run.outcome, PromptOutcome::Failed);
        assert_eq!(
            run.outcome.exit_result("display-session"),
            ExecutorExitResult::Failure
        );
        // Only the diagnostic prompt is ever resent; the original request is
        // never replayed.
        assert_eq!(run.prompts.len(), 1 + quick.len());
        assert!(
            run.prompts.iter().all(|prompt| prompt == &restart_prompt),
            "{:?}",
            run.prompts
        );
        assert!(logged_notices(&run).is_empty(), "{:?}", run.logged);
        let errors = logged_errors(&run);
        assert_eq!(errors.len(), 1, "{:?}", run.logged);
        assert!(errors[0].contains("automatic recovery exhausted"));
    }

    #[tokio::test]
    async fn cancellation_during_retries_never_requests_restart() {
        let long = [Duration::from_secs(3600)];
        let run = run_scripted_with(vec![task_stop_turn()], &long, true, USER_PROMPT, true).await;

        assert_eq!(run.outcome, PromptOutcome::Completed);
        assert_eq!(run.prompts, [USER_PROMPT, SILENT_TURN_RECOVERY_PROMPT]);
        assert!(run.logged.is_empty(), "{:?}", run.logged);
    }

    #[test]
    fn restart_is_limited_to_retrying_agents_and_one_attempt() {
        assert!(restart_on_exhaustion(true, USER_PROMPT));
        // Other ACP agents keep failing as before.
        assert!(!restart_on_exhaustion(false, USER_PROMPT));
        // A restarted process must not ask for another restart, even with a
        // profile's appended prompt.
        assert!(!restart_on_exhaustion(
            true,
            &format!("{UNRESPONSIVE_AGENT_RESTART_PROMPT} Use pnpm.")
        ));
        // Users quoting the text inside their own request are not restarts.
        assert!(restart_on_exhaustion(
            true,
            &format!("Fix this: {UNRESPONSIVE_AGENT_RESTART_PROMPT}")
        ));
    }

    #[tokio::test]
    async fn restart_resumes_saved_session_with_diagnostic_prompt() {
        let agent = FakeAgent::default();
        let test = TestManager::new();
        test.add_history("failed-run");
        test.manager
            .set_native_session_id("failed-run", "kimi-native")
            .unwrap();
        let original = test.manager.read_session_raw("failed-run").unwrap();

        let setup = establish_session(
            &agent,
            &test.manager,
            Path::new("/tmp/workspace"),
            Some("failed-run".to_string()),
            None,
            UNRESPONSIVE_AGENT_RESTART_PROMPT,
            true,
            None,
            &client(),
        )
        .await
        .unwrap();

        // The agent's own session is loaded rather than a new one created.
        assert_eq!(setup.acp_session_id, "kimi-native");
        assert!(agent.new_session_requests.lock().unwrap().is_empty());
        assert_eq!(agent.load_session_requests.lock().unwrap().len(), 1);
        // The restart sends only the diagnostic prompt, not the original request.
        assert_eq!(setup.prompt_to_send, UNRESPONSIVE_AGENT_RESTART_PROMPT);
        // Vibe Kanban's history continues in a new snapshot.
        assert_ne!(setup.display_session_id, "failed-run");
        assert_eq!(
            test.manager
                .read_session_raw(&setup.display_session_id)
                .unwrap(),
            original
        );
        assert_eq!(
            test.manager
                .native_session_id(&setup.display_session_id)
                .unwrap(),
            "kimi-native"
        );
    }

    #[tokio::test]
    async fn startup_failures_are_visible_and_fail_the_execution() {
        let (log_tx, mut log_rx) = mpsc::unbounded_channel();
        let (exit_tx, exit_rx) = tokio::sync::oneshot::channel();
        let exit_signal: ExitSignal = Arc::new(std::sync::Mutex::new(Some(exit_tx)));
        report_startup_failure(
            &log_tx,
            &exit_signal,
            "create session",
            &acp::Error::invalid_request(),
        );
        assert!(matches!(
            exit_rx.await.unwrap(),
            ExecutorExitResult::Failure
        ));
        assert!(matches!(
            log_rx.recv().await.unwrap().parse::<AcpEvent>().unwrap(),
            AcpEvent::Error(message) if message.contains("Failed to create session")
        ));
        assert!(take_exit_signal(&exit_signal).is_none());
    }
}
