use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::anyhow;
use async_trait::async_trait;
use command_group::AsyncGroupChild;
use db::{
    DBService,
    models::{
        coding_agent_turn::CodingAgentTurn,
        execution_process::{
            ExecutionContext, ExecutionProcess, ExecutionProcessRunReason, ExecutionProcessStatus,
        },
        execution_process_repo_state::ExecutionProcessRepoState,
        merge::Merge,
        repo::Repo,
        scratch::{DraftFollowUpData, Scratch, ScratchType},
        session::{Session, SessionError},
        workspace::Workspace,
        workspace_repo::WorkspaceRepo,
    },
};
use deployment::DeploymentError;
use executors::{
    actions::{
        Executable, ExecutorAction, ExecutorActionType,
        coding_agent_follow_up::CodingAgentFollowUpRequest,
        coding_agent_initial::CodingAgentInitialRequest,
    },
    approvals::{ExecutorApprovalService, NoopExecutorApprovalService},
    env::{ExecutionEnv, RepoContext},
    executors::{
        BaseCodingAgent, CancellationToken, ExecutorExitResult, ExecutorExitSignal,
        acp::{UNRESPONSIVE_AGENT_RESTART_PROMPT, is_unresponsive_agent_restart_prompt},
    },
    logs::{
        NormalizedEntryError, NormalizedEntryType,
        utils::patch::extract_normalized_entry_from_patch,
    },
};
use futures::{FutureExt, TryStreamExt, stream::select};
use git::GitService;
use serde_json::json;
use services::services::{
    analytics::AnalyticsContext,
    approvals::{Approvals, executor_approvals::ExecutorApprovalBridge},
    config::{Config, DEFAULT_COMMIT_REMINDER_PROMPT},
    container::{ContainerError, ContainerRef, ContainerService, SessionStartLocks},
    diff_stream::{self, DiffStreamHandle},
    file::FileService,
    notification::NotificationService,
    queued_message::{QueueStatus, QueuedMessageService},
    remote_client::RemoteClient,
    remote_sync,
};
use tokio::{sync::RwLock, task::JoinHandle};
use tokio_util::io::ReaderStream;
use utils::{
    log_msg::LogMsg,
    msg_store::MsgStore,
    text::{git_branch_id, short_uuid, truncate_to_char_boundary},
};
use uuid::Uuid;
use workspace_manager::{RepoWorkspaceInput, WorkspaceError, WorkspaceManager};

use crate::{
    command, copy,
    pty::PtyService,
    session_activity::{ActivityGuard, SessionActivity},
};

const WORKSPACE_TOUCH_DEBOUNCE: Duration = Duration::from_mins(2);

/// Maximum number of consecutive auto-continue follow-ups allowed for a
/// single session before we give up and finalize as failed.
const MAX_AUTO_CONTINUE_RETRIES: u32 = 3;
/// Backoff before resuming a session after a transient API stall.
const AUTO_CONTINUE_BACKOFF: Duration = Duration::from_secs(2);
/// Pause before starting a fresh process for an agent that stopped answering,
/// after the old process group has been killed. Stop can cancel it.
const UNRESPONSIVE_AGENT_RESTART_BACKOFF: Duration = Duration::from_secs(2);
/// How long to wait for a pending exit signal once the agent process exited on
/// its own. Covers executor cleanup, e.g. stopping background task groups.
const EXIT_SIGNAL_GRACE: Duration = Duration::from_secs(5);

/// True while the auto-continue chain is still under the retry cap.
fn under_retry_cap(attempts: u32) -> bool {
    attempts < MAX_AUTO_CONTINUE_RETRIES
}

/// Whether to finalize after a run, sending any queued message. A skipped next
/// action ends the chain: no later process will pick the queued message up.
fn run_ends_chain(
    already_finalized: bool,
    next_action_skipped: bool,
    should_finalize: bool,
) -> bool {
    !already_finalized && (next_action_skipped || should_finalize)
}

/// What an exit monitor decided before taking the session's start lock.
#[derive(Default)]
struct RunOutcome {
    /// Start the configured next action.
    start_next: bool,
    /// The configured next action won't run: the agent made no changes, or it
    /// failed to start.
    next_action_skipped: bool,
    /// A replacement or auto-continue now continues the session.
    already_finalized: bool,
    /// Resume the session after a transient Claude API stall.
    auto_continue: bool,
    ended_in_retryable_stall: bool,
    restart_requested: bool,
    /// Agent session to resume when the executor asked for a fresh process.
    restart_session: Option<String>,
    /// Notify and mark the turn unseen when the chain ends.
    notify: bool,
}

/// The session's state once a run settles, for deciding on its queued message.
struct QueueFacts {
    /// The run is a coding agent, and a newer one has started since.
    superseded: bool,
    /// The run genuinely failed as a coding agent, or was killed other than
    /// by Stop (which clears the queue itself).
    failed: bool,
    /// Nothing else in the session runs or has yet to settle.
    idle: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum QueueStep {
    Keep,
    Discard,
    Start,
}

/// A queued message is dropped when the latest coding agent fails, and
/// otherwise started by whichever run settles last. A superseded run has no
/// say on dropping it, but may still be the last to settle.
fn queue_step(facts: &QueueFacts) -> QueueStep {
    if facts.failed && !facts.superseded {
        QueueStep::Discard
    } else if facts.idle {
        QueueStep::Start
    } else {
        QueueStep::Keep
    }
}

/// What became of the session's queued message when a run settled.
#[derive(Debug, PartialEq, Eq)]
enum QueueOutcome {
    /// Nothing is queued: it was discarded, or there was none.
    Empty,
    /// It waits for another run in the session to settle, or its start failed.
    Pending,
    Started,
}

#[derive(Clone)]
pub struct LocalContainerService {
    db: DBService,
    workspace_manager: WorkspaceManager,
    child_store: Arc<RwLock<HashMap<Uuid, Arc<RwLock<AsyncGroupChild>>>>>,
    cancellation_tokens: Arc<RwLock<HashMap<Uuid, CancellationToken>>>,
    session_start_locks: SessionStartLocks,
    session_activity: SessionActivity,
    /// Agent session a queued message must resume, recorded by an agent that
    /// asked to be restarted but settled before the message could start:
    /// session id -> (that agent's execution id, agent session id).
    pending_restart_sessions: Arc<std::sync::Mutex<HashMap<Uuid, (Uuid, String)>>>,
    msg_stores: Arc<RwLock<HashMap<Uuid, Arc<MsgStore>>>>,
    /// Tracks background tasks that stream logs to the database.
    /// When stopping execution, we await these to ensure logs are fully persisted.
    db_stream_handles: Arc<RwLock<HashMap<Uuid, JoinHandle<()>>>>,
    exit_monitor_handles: Arc<RwLock<HashMap<Uuid, JoinHandle<()>>>>,
    workspace_touch_times: Arc<RwLock<HashMap<Uuid, Instant>>>,
    config: Arc<RwLock<Config>>,
    git: GitService,
    file_service: FileService,
    analytics: Option<AnalyticsContext>,
    approvals: Approvals,
    queued_message_service: QueuedMessageService,
    notification_service: NotificationService,
    remote_client: Option<RemoteClient>,
    merge_intents: Arc<RwLock<HashMap<Uuid, services::services::merge_commit::PendingMerge>>>,
    pty: PtyService,
}

impl LocalContainerService {
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        db: DBService,
        workspace_manager: WorkspaceManager,
        msg_stores: Arc<RwLock<HashMap<Uuid, Arc<MsgStore>>>>,
        config: Arc<RwLock<Config>>,
        git: GitService,
        file_service: FileService,
        analytics: Option<AnalyticsContext>,
        approvals: Approvals,
        queued_message_service: QueuedMessageService,
        remote_client: Option<RemoteClient>,
        pty: PtyService,
    ) -> Self {
        let child_store = Arc::new(RwLock::new(HashMap::new()));
        let cancellation_tokens = Arc::new(RwLock::new(HashMap::new()));
        let db_stream_handles = Arc::new(RwLock::new(HashMap::new()));
        let exit_monitor_handles = Arc::new(RwLock::new(HashMap::new()));
        let workspace_touch_times = Arc::new(RwLock::new(HashMap::new()));
        let notification_service = NotificationService::new(config.clone());

        let container = LocalContainerService {
            db,
            workspace_manager,
            child_store,
            cancellation_tokens,
            session_start_locks: SessionStartLocks::default(),
            session_activity: SessionActivity::default(),
            pending_restart_sessions: Arc::default(),
            msg_stores,
            db_stream_handles,
            exit_monitor_handles,
            workspace_touch_times,
            config,
            git,
            file_service,
            analytics,
            approvals,
            queued_message_service,
            notification_service,
            remote_client,
            merge_intents: Arc::new(RwLock::new(HashMap::new())),
            pty,
        };

        container.spawn_workspace_cleanup();

        container
    }

    fn map_workspace_manager_error(err: WorkspaceError) -> ContainerError {
        match err {
            WorkspaceError::Database(err) => ContainerError::Sqlx(err),
            WorkspaceError::Worktree(err) => ContainerError::Worktree(err),
            WorkspaceError::GitService(err) => ContainerError::GitServiceError(err),
            WorkspaceError::Io(err) => ContainerError::Io(err),
            WorkspaceError::NoRepositories => {
                ContainerError::Other(anyhow!("No repositories provided"))
            }
            WorkspaceError::Repo(err) => ContainerError::Other(anyhow!(err)),
            WorkspaceError::WorkspaceNotFound => {
                ContainerError::Other(anyhow!("Workspace not found"))
            }
            WorkspaceError::RepoAlreadyAttached => {
                ContainerError::Other(anyhow!("Repository already attached to workspace"))
            }
            WorkspaceError::BranchNotFound { repo_name, branch } => ContainerError::Other(anyhow!(
                "Branch '{}' does not exist in repository '{}'",
                branch,
                repo_name
            )),
            WorkspaceError::PartialCreation(msg) => ContainerError::Other(anyhow!(msg)),
        }
    }

    async fn workspace_repo_inputs(
        &self,
        workspace_id: Uuid,
    ) -> Result<(Vec<Repo>, Vec<RepoWorkspaceInput>), ContainerError> {
        let workspace_repos =
            WorkspaceRepo::find_by_workspace_id(&self.db.pool, workspace_id).await?;
        if workspace_repos.is_empty() {
            return Err(ContainerError::Other(anyhow!(
                "Workspace has no repositories configured"
            )));
        }

        let repositories =
            WorkspaceRepo::find_repos_for_workspace(&self.db.pool, workspace_id).await?;
        let target_branches: HashMap<_, _> = workspace_repos
            .iter()
            .map(|wr| (wr.repo_id, wr.target_branch.clone()))
            .collect();

        let workspace_inputs: Vec<RepoWorkspaceInput> = repositories
            .iter()
            .map(|repo| {
                let target_branch = target_branches.get(&repo.id).cloned().ok_or_else(|| {
                    ContainerError::Other(anyhow!(
                        "Missing target branch mapping for repo {} in workspace {}",
                        repo.id,
                        workspace_id
                    ))
                })?;
                Ok(RepoWorkspaceInput::new(repo.clone(), target_branch))
            })
            .collect::<Result<_, ContainerError>>()?;

        Ok((repositories, workspace_inputs))
    }

    async fn get_child_from_store(&self, id: &Uuid) -> Option<Arc<RwLock<AsyncGroupChild>>> {
        let map = self.child_store.read().await;
        map.get(id).cloned()
    }

    async fn add_child_to_store(&self, id: Uuid, exec: AsyncGroupChild) {
        let mut map = self.child_store.write().await;
        map.insert(id, Arc::new(RwLock::new(exec)));
    }

    async fn remove_child_from_store(&self, id: &Uuid) {
        let mut map = self.child_store.write().await;
        map.remove(id);
    }

    async fn add_cancellation_token(&self, id: Uuid, token: CancellationToken) {
        let mut map = self.cancellation_tokens.write().await;
        map.insert(id, token);
    }

    async fn take_cancellation_token(&self, id: &Uuid) -> Option<CancellationToken> {
        let mut map = self.cancellation_tokens.write().await;
        map.remove(id)
    }

    async fn add_db_stream_handle(&self, id: Uuid, handle: JoinHandle<()>) {
        let mut map = self.db_stream_handles.write().await;
        map.insert(id, handle);
    }

    async fn take_db_stream_handle(&self, id: &Uuid) -> Option<JoinHandle<()>> {
        let mut map = self.db_stream_handles.write().await;
        map.remove(id)
    }

    async fn add_exit_monitor_handle(&self, id: Uuid, handle: JoinHandle<()>) {
        let mut map = self.exit_monitor_handles.write().await;
        map.insert(id, handle);
    }

    async fn take_exit_monitor_handle(&self, id: &Uuid) -> Option<JoinHandle<()>> {
        let mut map = self.exit_monitor_handles.write().await;
        map.remove(id)
    }

    /// Kill any terminal shells running inside `workspace_dir`.
    ///
    /// Their working directory is about to be deleted or replaced, and a live shell
    /// there keeps the directory open — on Windows that blocks removal outright.
    async fn close_workspace_terminals(&self, workspace_id: Uuid, workspace_dir: &Path) {
        let closed = self.pty.close_sessions_under(workspace_dir).await;
        if closed > 0 {
            tracing::info!(
                "Closed {} terminal session(s) in workspace {} before touching its worktrees",
                closed,
                workspace_id
            );
        }
    }

    async fn cleanup_workspace(&self, workspace: &Workspace) {
        let Some(container_ref) = &workspace.container_ref else {
            return;
        };
        let workspace_dir = PathBuf::from(container_ref);

        self.close_workspace_terminals(workspace.id, &workspace_dir)
            .await;

        let repositories = WorkspaceRepo::find_repos_for_workspace(&self.db.pool, workspace.id)
            .await
            .unwrap_or_default();

        if repositories.is_empty() {
            tracing::warn!(
                "No repositories found for workspace {}, cleaning up workspace directory only",
                workspace.id
            );
            if workspace_dir.exists() {
                let dir = workspace_dir.clone();
                if let Err(e) =
                    tokio::task::spawn_blocking(move || utils::fs::remove_dir_all_with_retry(&dir))
                        .await
                        .unwrap_or_else(|join_err| Err(std::io::Error::other(join_err.to_string())))
                {
                    tracing::warn!("Failed to remove workspace directory: {}", e);
                }
            }
        } else {
            WorkspaceManager::cleanup_workspace(&workspace_dir, &repositories)
                .await
                .unwrap_or_else(|e| {
                    tracing::warn!(
                        "Failed to clean up workspace for workspace {}: {}",
                        workspace.id,
                        e
                    );
                });
        }

        let _ = Workspace::mark_worktree_deleted(&self.db.pool, workspace.id).await;
    }

    async fn cleanup_expired_workspaces(&self) -> Result<(), DeploymentError> {
        if std::env::var("DISABLE_WORKTREE_CLEANUP").is_ok() {
            tracing::info!(
                "Expired workspace cleanup is disabled via DISABLE_WORKTREE_CLEANUP environment variable"
            );
            return Ok(());
        }

        let expired_workspaces = Workspace::find_expired_for_cleanup(&self.db.pool).await?;
        if expired_workspaces.is_empty() {
            tracing::debug!("No expired workspaces found");
            return Ok(());
        }
        tracing::info!(
            "Found {} expired workspaces to clean up",
            expired_workspaces.len()
        );
        for workspace in &expired_workspaces {
            self.cleanup_workspace(workspace).await;
        }
        Ok(())
    }

    fn spawn_workspace_cleanup(&self) {
        let container = self.clone();
        tokio::spawn(async move {
            container
                .workspace_manager
                .cleanup_orphan_workspaces()
                .await;

            let mut cleanup_interval =
                tokio::time::interval(tokio::time::Duration::from_secs(1800)); // 30 minutes
            loop {
                cleanup_interval.tick().await;
                tracing::info!("Starting periodic workspace cleanup...");
                container
                    .cleanup_expired_workspaces()
                    .await
                    .unwrap_or_else(|e| {
                        tracing::error!("Failed to clean up expired workspaces: {}", e)
                    });
            }
        });
    }

    /// Record the current HEAD commit for each repository as the "after" state.
    /// Errors are silently ignored since this runs after the main execution completes
    /// and failure should not block process finalization.
    async fn update_after_head_commits(&self, exec_id: Uuid) {
        if let Ok(ctx) = ExecutionProcess::load_context(&self.db.pool, exec_id).await {
            let workspace_root = self.workspace_to_current_dir(&ctx.workspace);
            for repo in &ctx.repos {
                let repo_path = workspace_root.join(&repo.name);
                if let Ok(head) = self.git().get_head_info(&repo_path) {
                    let _ = ExecutionProcessRepoState::update_after_head_commit(
                        &self.db.pool,
                        exec_id,
                        repo.id,
                        &head.oid,
                    )
                    .await;
                }
            }
        }
    }

    /// Get the commit message based on the execution run reason.
    async fn get_commit_message(&self, ctx: &ExecutionContext) -> String {
        match ctx.execution_process.run_reason {
            ExecutionProcessRunReason::CodingAgent => {
                // Try to retrieve the task summary from the coding agent turn
                // otherwise fallback to default message
                match CodingAgentTurn::find_by_execution_process_id(
                    &self.db().pool,
                    ctx.execution_process.id,
                )
                .await
                {
                    Ok(Some(turn)) if turn.summary.is_some() => turn.summary.unwrap(),
                    Ok(_) => {
                        tracing::debug!(
                            "No summary found for execution process {}, using default message",
                            ctx.execution_process.id
                        );
                        format!(
                            "Commit changes from coding agent for workspace {}",
                            ctx.workspace.id
                        )
                    }
                    Err(e) => {
                        tracing::debug!(
                            "Failed to retrieve summary for execution process {}: {}",
                            ctx.execution_process.id,
                            e
                        );
                        format!(
                            "Commit changes from coding agent for workspace {}",
                            ctx.workspace.id
                        )
                    }
                }
            }
            ExecutionProcessRunReason::CleanupScript => {
                format!("Cleanup script changes for workspace {}", ctx.workspace.id)
            }
            _ => format!(
                "Changes from execution process {}",
                ctx.execution_process.id
            ),
        }
    }

    /// Check which repos have uncommitted changes. Fails if any repo is inaccessible.
    fn check_repos_for_changes(
        &self,
        workspace_root: &Path,
        repos: &[Repo],
    ) -> Result<Vec<(Repo, PathBuf)>, ContainerError> {
        let git = GitService::new();
        let mut repos_with_changes = Vec::new();

        for repo in repos {
            let worktree_path = workspace_root.join(&repo.name);

            match git.get_worktree_status(&worktree_path) {
                Ok(ws) if !ws.entries.is_empty() => {
                    repos_with_changes.push((repo.clone(), worktree_path));
                }
                Ok(_) => {
                    tracing::debug!("No changes in repo '{}'", repo.name);
                }
                Err(e) => {
                    return Err(ContainerError::Other(anyhow!(
                        "Pre-flight check failed for repo '{}': {}",
                        repo.name,
                        e
                    )));
                }
            }
        }

        Ok(repos_with_changes)
    }

    async fn has_commits_from_execution(
        &self,
        ctx: &ExecutionContext,
    ) -> Result<bool, ContainerError> {
        let workspace_root = self.workspace_to_current_dir(&ctx.workspace);

        let repo_states = ExecutionProcessRepoState::find_by_execution_process_id(
            &self.db.pool,
            ctx.execution_process.id,
        )
        .await?;

        for repo in &ctx.repos {
            let repo_path = workspace_root.join(&repo.name);
            let current_head = self.git().get_head_info(&repo_path).ok().map(|h| h.oid);

            let before_head = repo_states
                .iter()
                .find(|s| s.repo_id == repo.id)
                .and_then(|s| s.before_head_commit.clone());

            if current_head != before_head {
                return Ok(true);
            }
        }

        Ok(false)
    }

    /// Commit changes to each repo. Logs failures but continues with other repos.
    fn commit_repos(&self, repos_with_changes: Vec<(Repo, PathBuf)>, message: &str) -> bool {
        let mut any_committed = false;

        for (repo, worktree_path) in repos_with_changes {
            tracing::debug!(
                "Committing changes for repo '{}' at {:?}",
                repo.name,
                &worktree_path
            );

            match self.git().commit(&worktree_path, message) {
                Ok(true) => {
                    any_committed = true;
                    tracing::info!("Committed changes in repo '{}'", repo.name);
                }
                Ok(false) => {
                    tracing::warn!("No changes committed in repo '{}' (unexpected)", repo.name);
                }
                Err(e) => {
                    tracing::warn!("Failed to commit in repo '{}': {}", repo.name, e);
                }
            }
        }

        any_committed
    }

    /// Spawn a background task that polls the child process for completion and
    /// cleans up the execution entry when it exits.
    fn spawn_exit_monitor(
        &self,
        exec_id: &Uuid,
        exit_signal: Option<ExecutorExitSignal>,
        activity: Option<ActivityGuard>,
    ) -> JoinHandle<()> {
        let exec_id = *exec_id;
        let child_store = self.child_store.clone();
        let msg_stores = self.msg_stores.clone();
        let db = self.db.clone();
        let config = self.config.clone();
        let container = self.clone();
        let analytics = self.analytics.clone();

        let mut process_exit_rx = self.spawn_os_exit_watcher(exec_id);

        tokio::spawn(async move {
            let mut activity = activity;
            let has_exit_signal = exit_signal.is_some();
            let mut exit_signal_future = exit_signal
                .map(|rx| rx.boxed()) // wait for result
                .unwrap_or_else(|| std::future::pending().boxed()); // no signal, stall forever

            let mut status_result: std::io::Result<std::process::ExitStatus>;
            // Agent session to resume when the executor asked for a fresh agent
            // process instead of failing outright.
            let mut restart_session: Option<String> = None;

            // Wait for process to exit, or exit signal from executor
            tokio::select! {
                // Exit signal with result.
                // Some coding agent processes do not automatically exit after processing the user request; instead the executor
                // signals when processing has finished to gracefully kill the process.
                exit_result = &mut exit_signal_future => {
                    // Executor signaled completion: kill group and use the provided result
                    if let Some(child_lock) = child_store.read().await.get(&exec_id).cloned() {
                        let mut child = child_lock.write().await ;
                        if let Err(err) = command::kill_process_group(&mut child).await {
                            tracing::error!("Failed to kill process group after exit signal: {} {}", exec_id, err);
                        }
                    }

                    // Map the exit result to appropriate exit status
                    status_result = match exit_result {
                        Ok(ExecutorExitResult::Success) => Ok(success_exit_status()),
                        Ok(ExecutorExitResult::Failure) => Ok(failure_exit_status()),
                        Ok(ExecutorExitResult::RestartRequested { session_id }) => {
                            restart_session = Some(session_id);
                            Ok(failure_exit_status())
                        }
                        Err(_) => Ok(success_exit_status()), // Channel closed, assume success
                    };
                }
                // Process exit
                exit_status_result = &mut process_exit_rx => {
                    status_result = exit_status_result.unwrap_or_else(|e| Err(std::io::Error::other(e)));
                    // The executor cleans up (cancelling the session, stopping
                    // background tasks) before signalling, and the agent may
                    // exit meanwhile. Don't lose a restart request to that race.
                    if has_exit_signal
                        && let Ok(Ok(ExecutorExitResult::RestartRequested { session_id })) =
                            tokio::time::timeout(EXIT_SIGNAL_GRACE, &mut exit_signal_future).await
                    {
                        restart_session = Some(session_id);
                        status_result = Ok(failure_exit_status());
                    }
                }
            }

            // Decide on a restart before recording completion: the interrupted
            // run stays Running, and so stoppable, until the replacement starts.
            let restart_requested = restart_session.is_some();
            let restarted = match restart_session.clone() {
                Some(agent_session_id) => {
                    container
                        .try_restart_unresponsive_agent(exec_id, agent_session_id)
                        .await
                }
                None => false,
            };

            let (exit_code, status) = match status_result {
                Ok(exit_status) => {
                    let code = exit_status.code().unwrap_or(-1) as i64;
                    let status = if exit_status.success() {
                        ExecutionProcessStatus::Completed
                    } else {
                        ExecutionProcessStatus::Failed
                    };
                    (Some(code), status)
                }
                Err(_) => (None, ExecutionProcessStatus::Failed),
            };

            if let Err(e) =
                ExecutionProcess::update_completion_if_running(&db.pool, exec_id, status, exit_code)
                    .await
            {
                tracing::error!("Failed to update execution process completion: {}", e);
            }

            let loaded = ExecutionProcess::load_context(&db.pool, exec_id).await;
            if let Err(e) = &loaded {
                tracing::error!("Failed to load context for execution {}: {}", exec_id, e);
                if let Some(activity) = activity.take() {
                    container.settle_without_context(activity).await;
                }
            }
            if let Ok(ctx) = loaded {
                if matches!(
                    ctx.execution_process.run_reason,
                    ExecutionProcessRunReason::MergeCommitMessage
                ) {
                    container.complete_merge_commit_message(&ctx).await;
                    if let Some(activity) = activity.take() {
                        container
                            .settle_run(&ctx, activity, RunOutcome::default())
                            .await;
                    }
                } else {
                    // Update executor session summary if available
                    if let Err(e) = container.update_executor_session_summary(&exec_id).await {
                        tracing::warn!("Failed to update executor session summary: {}", e);
                    }

                    let success = matches!(
                        ctx.execution_process.status,
                        ExecutionProcessStatus::Completed
                    ) && exit_code == Some(0);

                    let cleanup_done = matches!(
                        ctx.execution_process.run_reason,
                        ExecutionProcessRunReason::CleanupScript
                    ) && !matches!(
                        ctx.execution_process.status,
                        ExecutionProcessStatus::Running
                    );

                    let mut run = RunOutcome {
                        // A replacement process now continues the session.
                        already_finalized: restarted,
                        restart_requested,
                        restart_session: restart_session.clone(),
                        notify: true,
                        ..RunOutcome::default()
                    };

                    if success || cleanup_done {
                        // Commit changes (if any) and get feedback about whether changes were made
                        let changes_committed = match container.try_commit_changes(&ctx).await {
                            Ok(committed) => committed,
                            Err(e) => {
                                tracing::error!("Failed to commit changes after execution: {}", e);
                                // Treat commit failures as if changes were made to be safe
                                true
                            }
                        };

                        let should_start_next = if matches!(
                            ctx.execution_process.run_reason,
                            ExecutionProcessRunReason::CodingAgent
                        ) {
                            // Check if agent made commits OR if we just committed uncommitted changes
                            changes_committed
                                || container
                                    .has_commits_from_execution(&ctx)
                                    .await
                                    .unwrap_or(false)
                        } else {
                            true
                        };

                        if should_start_next {
                            run.start_next = true;
                        } else {
                            tracing::info!(
                                "Skipping cleanup script for workspace {} - no changes made by coding agent",
                                ctx.workspace.id
                            );
                            // The chain ends here even if a next action is configured.
                            run.next_action_skipped = true;
                        }
                    }

                    // Auto-continue transient Claude API stalls (e.g. "Response stalled mid-stream").
                    let is_claude = ctx
                        .execution_process
                        .executor_action()
                        .ok()
                        .and_then(|a| a.base_executor())
                        == Some(BaseCodingAgent::ClaudeCode);

                    let auto_continue_enabled =
                        { config.read().await.auto_continue_on_api_stall_enabled };

                    // A retryable stall is a transient interruption, not a genuine failure:
                    // the CLI gave up mid-turn on a recoverable API error. Both the
                    // auto-continue path and the queued-message path key off this.
                    run.ended_in_retryable_stall = is_claude
                        && matches!(
                            ctx.execution_process.run_reason,
                            ExecutionProcessRunReason::CodingAgent
                        )
                        && matches!(ctx.execution_process.status, ExecutionProcessStatus::Failed)
                        && container.last_turn_ended_in_retryable_stall(&exec_id);

                    if !run.already_finalized
                        && auto_continue_enabled
                        && run.ended_in_retryable_stall
                        && !container.queued_message_service.has_queued(ctx.session.id)
                    {
                        // `consecutive_auto_continue_count` counts auto-continues STRICTLY BEFORE
                        // exec_id. The just-failed process is itself an auto-continue from the 2nd
                        // stall onward, so count it too — otherwise the chain overshoots the cap by
                        // one (4 spawned instead of 3).
                        let prior = container
                            .consecutive_auto_continue_count(ctx.session.id, exec_id)
                            .await;
                        let attempts_so_far = prior.saturating_add(
                            if is_auto_continue_process(&ctx.execution_process) {
                                1
                            } else {
                                0
                            },
                        );
                        if under_retry_cap(attempts_so_far) {
                            tracing::info!(
                                "Auto-continuing session {} after transient Claude API stall (attempt {} of {})",
                                ctx.session.id,
                                attempts_so_far + 1,
                                MAX_AUTO_CONTINUE_RETRIES
                            );
                            tokio::time::sleep(AUTO_CONTINUE_BACKOFF).await;
                            run.auto_continue = true;
                        } else {
                            tracing::warn!(
                                "Session {} hit auto-continue cap ({}); finalizing as failed",
                                ctx.session.id,
                                MAX_AUTO_CONTINUE_RETRIES
                            );
                        }
                    }

                    if let Some(activity) = activity.take() {
                        container.settle_run(&ctx, activity, run).await;
                    }

                    // Fire analytics event when CodingAgent execution has finished
                    if config.read().await.analytics_enabled
                        && matches!(
                            &ctx.execution_process.run_reason,
                            ExecutionProcessRunReason::CodingAgent
                        )
                        && let Some(analytics) = &analytics
                    {
                        analytics.analytics_service.track_event(&analytics.user_id, "task_attempt_finished", Some(json!({
                        "workspace_id": ctx.workspace.id.to_string(),
                        "session_id": ctx.session.id.to_string(),
                        "execution_success": matches!(ctx.execution_process.status, ExecutionProcessStatus::Completed),
                        "exit_code": ctx.execution_process.exit_code,
                    })));
                    }

                    // Sync workspace to remote after CodingAgent execution
                    if matches!(
                        &ctx.execution_process.run_reason,
                        ExecutionProcessRunReason::CodingAgent
                    ) && let Some(client) = &container.remote_client
                    {
                        let stats = diff_stream::compute_diff_stats(
                            &container.db.pool,
                            &container.git,
                            &ctx.workspace,
                        )
                        .await;
                        let workspace_name =
                            Workspace::find_by_id_with_status(&container.db.pool, ctx.workspace.id)
                                .await
                                .ok()
                                .flatten()
                                .and_then(|ws| ws.workspace.name);
                        let client = client.clone();
                        let workspace_id = ctx.workspace.id;
                        let archived = ctx.workspace.archived;
                        tokio::spawn(async move {
                            remote_sync::sync_workspace_to_remote(
                                &client,
                                workspace_id,
                                workspace_name.map(Some),
                                Some(archived),
                                stats.as_ref(),
                            )
                            .await;
                        });
                    }
                }
            }

            // Now that commit/next-action/finalization steps for this process are complete,
            // capture the HEAD OID as the definitive "after" state (best-effort).
            container.update_after_head_commits(exec_id).await;

            // Wait for DB persistence to complete before cleaning up MsgStore
            let db_stream_handle = container.take_db_stream_handle(&exec_id).await;
            if let Some(msg_arc) = msg_stores.write().await.remove(&exec_id) {
                msg_arc.push_finished();
                tracing::debug!(
                    exec_id = %exec_id,
                    "finalized log store (pushed Finished, evicted from memory); streams for this process will now terminate"
                );
            }
            if let Some(handle) = db_stream_handle {
                let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
            }

            // SIGKILL any orphaned children (e.g. MCP servers) still in the
            // process group. The executor itself is already done — either it
            // exited naturally or was killed in the exit-signal branch above.
            if let Some(child_lock) = child_store.read().await.get(&exec_id).cloned() {
                let mut child = child_lock.write().await;
                let _ = child.start_kill();
            }
            child_store.write().await.remove(&exec_id);
        })
    }

    fn spawn_os_exit_watcher(
        &self,
        exec_id: Uuid,
    ) -> tokio::sync::oneshot::Receiver<std::io::Result<std::process::ExitStatus>> {
        let (tx, rx) = tokio::sync::oneshot::channel::<std::io::Result<std::process::ExitStatus>>();
        let child_store = self.child_store.clone();
        tokio::spawn(async move {
            let wait_started = Instant::now();
            let mut warned_long_running = false;
            loop {
                let child_lock = {
                    let map = child_store.read().await;
                    map.get(&exec_id).cloned()
                };
                if let Some(child_lock) = child_lock {
                    let mut child_handler = child_lock.write().await;
                    match child_handler.try_wait() {
                        Ok(Some(status)) => {
                            tracing::debug!(
                                exec_id = %exec_id,
                                elapsed_secs = wait_started.elapsed().as_secs_f64(),
                                "process group fully exited; reporting completion"
                            );
                            let _ = tx.send(Ok(status));
                            break;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            let _ = tx.send(Err(e));
                            break;
                        }
                    }
                } else {
                    let _ = tx.send(Err(io::Error::other(format!(
                        "Child handle missing for {exec_id}"
                    ))));
                    break;
                }
                // Diagnostic (one-shot, only for unusually long-lived groups): a
                // process whose group never finishes exiting (e.g. a cleanup
                // script like `pnpm test` that leaves an orphaned child alive in
                // the group / Windows Job Object) stays "running" here, so its
                // status is never updated and its log store is never finalized.
                // This is also normal for long agent turns and dev servers, hence
                // a single debug line past a high threshold rather than repeated
                // warnings.
                if !warned_long_running && wait_started.elapsed() >= Duration::from_secs(300) {
                    warned_long_running = true;
                    tracing::debug!(
                        exec_id = %exec_id,
                        waited_secs = wait_started.elapsed().as_secs(),
                        "process group still running after 5m without exit; expected for long agent turns / dev servers, but if this process looks finished in the UI its log store is not finalized yet"
                    );
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        });
        rx
    }

    fn dir_name_from_workspace(workspace_id: &Uuid, task_title: &str) -> String {
        let task_title_id = git_branch_id(task_title);
        format!("{}-{}", short_uuid(workspace_id), task_title_id)
    }

    async fn track_child_msgs_in_store(
        &self,
        id: Uuid,
        child: &mut AsyncGroupChild,
    ) -> Result<(), ContainerError> {
        let store = self
            .get_msg_store_by_id(&id)
            .await
            .ok_or_else(|| ContainerError::Other(anyhow!("MsgStore not found for execution")))?;
        let out = child.inner().stdout.take().expect("no stdout");
        let err = child.inner().stderr.take().expect("no stderr");

        // Map stdout bytes -> LogMsg::Stdout
        let out = ReaderStream::new(out)
            .map_ok(|chunk| LogMsg::Stdout(String::from_utf8_lossy(&chunk).into_owned()));

        // Map stderr bytes -> LogMsg::Stderr
        let err = ReaderStream::new(err)
            .map_ok(|chunk| LogMsg::Stderr(String::from_utf8_lossy(&chunk).into_owned()));

        // If you have a JSON Patch source, map it to LogMsg::JsonPatch too, then select all three.

        // Merge and forward into the store
        let merged = select(out, err); // Stream<Item = Result<LogMsg, io::Error>>
        store.clone().spawn_forwarder(merged);
        Ok(())
    }

    /// Create a live diff log stream for ongoing attempts for WebSocket
    /// Returns a stream that owns the filesystem watcher - when dropped, watcher is cleaned up
    async fn create_live_diff_stream(
        &self,
        args: diff_stream::DiffStreamArgs,
    ) -> Result<DiffStreamHandle, ContainerError> {
        diff_stream::create(args)
            .await
            .map_err(|e| ContainerError::Other(anyhow!("{e}")))
    }

    /// Extract the last assistant message from the MsgStore history
    fn extract_last_assistant_message(&self, exec_id: &Uuid) -> Option<String> {
        // Get the MsgStore for this execution
        let msg_stores = self.msg_stores.try_read().ok()?;
        let msg_store = msg_stores.get(exec_id)?;

        // Get the history and scan in reverse for the last assistant message
        let history = msg_store.get_history();

        for msg in history.iter().rev() {
            if let LogMsg::JsonPatch(patch) = msg {
                // Try to extract a NormalizedEntry from the patch
                if let Some((_, entry)) = extract_normalized_entry_from_patch(patch)
                    && matches!(entry.entry_type, NormalizedEntryType::AssistantMessage)
                {
                    let content = entry.content.trim();
                    if !content.is_empty() {
                        const MAX_SUMMARY_LENGTH: usize = 4096;
                        if content.len() > MAX_SUMMARY_LENGTH {
                            let truncated = truncate_to_char_boundary(content, MAX_SUMMARY_LENGTH);
                            return Some(format!("{truncated}..."));
                        }
                        return Some(content.to_string());
                    }
                }
            }
        }

        None
    }

    /// Does the MsgStore history for this execution end in a retryable API stall?
    fn last_turn_ended_in_retryable_stall(&self, exec_id: &Uuid) -> bool {
        let Some(msg_stores) = self.msg_stores.try_read().ok() else {
            return false;
        };
        let Some(msg_store) = msg_stores.get(exec_id) else {
            return false;
        };
        history_has_retryable_stall(&msg_store.get_history())
    }

    /// How many of the most-recent *consecutive* coding-agent processes for this
    /// session (excluding `before_exec_id`) were auto-continue follow-ups. Used to
    /// cap auto-continue depth. Stateless / restart-safe: reads the persisted
    /// `executor_action` column.
    async fn consecutive_auto_continue_count(&self, session_id: Uuid, before_exec_id: Uuid) -> u32 {
        let procs =
            match ExecutionProcess::find_by_session_id(&self.db.pool, session_id, false).await {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!("consecutive_auto_continue_count query failed: {e}");
                    return u32::MAX; // fail closed: treat as "at cap", do not retry
                }
            };
        let mut count = 0;
        // find_by_session_id returns ASC by created_at; walk newest-first.
        for p in procs.iter().rev() {
            if p.id == before_exec_id {
                continue;
            }
            if p.run_reason != ExecutionProcessRunReason::CodingAgent {
                break;
            }
            if is_auto_continue_process(p) {
                count += 1;
            } else {
                break;
            }
        }
        count
    }

    /// Update the coding agent turn summary with the final assistant message
    async fn update_executor_session_summary(&self, exec_id: &Uuid) -> Result<(), anyhow::Error> {
        // Check if there's a coding agent turn for this execution process
        let turn = CodingAgentTurn::find_by_execution_process_id(&self.db.pool, *exec_id).await?;

        if let Some(turn) = turn {
            // Only update if summary is not already set
            if turn.summary.is_none() {
                if let Some(summary) = self.extract_last_assistant_message(exec_id) {
                    CodingAgentTurn::update_summary(&self.db.pool, *exec_id, &summary).await?;
                } else {
                    tracing::debug!("No assistant message found for execution {}", exec_id);
                }
            }
        }

        Ok(())
    }

    /// Copy project files and workspace attachments to the workspace.
    /// Skips files that already exist (fast no-op if all exist).
    async fn copy_files_and_images(
        &self,
        workspace_dir: &Path,
        workspace: &Workspace,
    ) -> Result<(), ContainerError> {
        let repos = WorkspaceRepo::find_repos_with_copy_files(&self.db.pool, workspace.id).await?;

        for repo in &repos {
            if let Some(copy_files) = &repo.copy_files
                && !copy_files.trim().is_empty()
            {
                let worktree_path = workspace_dir.join(&repo.name);
                self.copy_project_files(&repo.path, &worktree_path, copy_files)
                    .await
                    .unwrap_or_else(|e| {
                        tracing::warn!(
                            "Failed to copy project files for repo '{}': {}",
                            repo.name,
                            e
                        );
                    });
            }
        }

        let agent_working_dir = Session::find_latest_by_workspace_id(&self.db.pool, workspace.id)
            .await?
            .and_then(|session| session.agent_working_dir);

        if let Err(e) = self
            .file_service
            .copy_files_by_workspace_to_worktree(
                workspace_dir,
                workspace.id,
                agent_working_dir.as_deref(),
            )
            .await
        {
            tracing::warn!("Failed to copy workspace files to workspace: {}", e);
        }

        Ok(())
    }

    /// Create workspace-level CLAUDE.md and AGENTS.md files that import from each repo.
    /// Uses the @import syntax to reference each repo's config files.
    /// Skips creating files if they already exist or if no repos have the source file.
    async fn create_workspace_config_files(
        workspace_dir: &Path,
        repos: &[Repo],
    ) -> Result<(), ContainerError> {
        const CONFIG_FILES: [&str; 2] = ["CLAUDE.md", "AGENTS.md"];

        for config_file in CONFIG_FILES {
            let workspace_config_path = workspace_dir.join(config_file);

            if workspace_config_path.exists() {
                tracing::trace!(
                    "Workspace config file {} already exists, skipping",
                    config_file
                );
                continue;
            }

            let mut import_lines = Vec::new();
            for repo in repos {
                let repo_config_path = workspace_dir.join(&repo.name).join(config_file);
                if repo_config_path.exists() {
                    import_lines.push(format!("@{}/{}", repo.name, config_file));
                }
            }

            if import_lines.is_empty() {
                tracing::trace!(
                    "No repos have {}, skipping workspace config creation",
                    config_file
                );
                continue;
            }

            let content = import_lines.join("\n") + "\n";
            if let Err(e) = tokio::fs::write(&workspace_config_path, &content).await {
                tracing::warn!(
                    "Failed to create workspace config file {}: {}",
                    config_file,
                    e
                );
                continue;
            }

            tracing::info!(
                "Created workspace {} with {} import(s)",
                config_file,
                import_lines.len()
            );
        }

        Ok(())
    }

    pub async fn take_pending_merge(
        &self,
        execution_process_id: &Uuid,
    ) -> Option<services::services::merge_commit::PendingMerge> {
        self.merge_intents
            .write()
            .await
            .remove(execution_process_id)
    }

    /// Completes a `MergeCommitMessage` execution: reads the agent-written
    /// commit message, performs the squash merge (falling back to the stored
    /// default message when generation did not produce a usable message),
    /// records the merge, syncs to remote, and archives the workspace.
    async fn complete_merge_commit_message(&self, ctx: &ExecutionContext) {
        let exec_id = ctx.execution_process.id;

        // The pending intent is inserted via a spawned task in
        // `register_pending_merge`, so there is a small window where it may not
        // be visible yet. Retry briefly before giving up.
        let mut pending = None;
        for _ in 0..10 {
            if let Some(p) = self.take_pending_merge(&exec_id).await {
                pending = Some(p);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let Some(pending) = pending else {
            tracing::warn!("No pending merge intent for execution {exec_id}; skipping merge");
            return;
        };

        // Read the agent-written message file (best-effort), then remove it.
        let generated = tokio::fs::read_to_string(&pending.message_file).await.ok();
        let _ = tokio::fs::remove_file(&pending.message_file).await;

        let succeeded = matches!(
            ctx.execution_process.status,
            ExecutionProcessStatus::Completed
        );
        let generated = if succeeded { generated } else { None };
        if !succeeded || generated.as_deref().map(str::trim).unwrap_or("").is_empty() {
            tracing::warn!(
                "Merge-commit-message generation for {exec_id} did not produce a message; \
                 falling back to the default commit message"
            );
        }

        let commit_message = services::services::merge_commit::select_merge_commit_message(
            generated,
            &pending.fallback_message,
        );

        let merge_commit_id = match self.git.merge_changes(
            &pending.repo_path,
            &pending.worktree_path,
            &pending.source_branch,
            &pending.target_branch,
            &commit_message,
        ) {
            Ok(id) => id,
            Err(e) => {
                tracing::error!(
                    "Failed to merge workspace {} after message generation: {e}",
                    ctx.workspace.id
                );
                return;
            }
        };

        if let Err(e) = Merge::create_direct(
            &self.db.pool,
            ctx.workspace.id,
            pending.repo_id,
            &pending.target_branch,
            &merge_commit_id,
        )
        .await
        {
            tracing::error!(
                "Failed to record merge for workspace {}: {e}",
                ctx.workspace.id
            );
        }

        if let Some(client) = &self.remote_client {
            let client = client.clone();
            let workspace_id = ctx.workspace.id;
            tokio::spawn(async move {
                remote_sync::sync_local_workspace_merge_to_remote(&client, workspace_id).await;
            });
        }

        if let Err(e) = self.archive_workspace_after_merge(&ctx.workspace).await {
            tracing::error!("Failed to archive workspace {}: {e}", ctx.workspace.id);
        }

        // Fire analytics event for parity with the synchronous merge path.
        if self.config.read().await.analytics_enabled
            && let Some(analytics) = &self.analytics
        {
            analytics.analytics_service.track_event(
                &analytics.user_id,
                "task_attempt_merged",
                Some(json!({ "workspace_id": ctx.workspace.id.to_string() })),
            );
        }
    }

    /// Second half of an exit monitor, run under the session's start lock:
    /// start the next action or an auto-continue, hand the queued message on,
    /// then notify. The lock orders this against queueing, cancelling, Stop
    /// and every other start in the session.
    async fn settle_run(
        &self,
        ctx: &ExecutionContext,
        activity: ActivityGuard,
        mut run: RunOutcome,
    ) {
        let start_guard = self.session_start_locks.lock(ctx.session.id).await;
        // Re-read: Stop may have killed or flagged this run in the meantime.
        let fresh = ExecutionProcess::load_context(&self.db.pool, ctx.execution_process.id)
            .await
            .ok();
        let ctx = fresh.as_ref().unwrap_or(ctx);
        // Flagged by Stop, which also cleared the queue.
        let stop_requested = activity.is_stopped();
        let stopped =
            stop_requested || ctx.execution_process.status == ExecutionProcessStatus::Killed;

        if run.start_next {
            if stopped {
                run.next_action_skipped = true;
            } else if let Err(e) = self.try_start_next_action(ctx, &start_guard).await {
                tracing::error!("Failed to start next action after completion: {}", e);
                run.next_action_skipped = true;
            }
        }

        if run.auto_continue {
            // The user may have stopped, started or queued a follow-up during
            // the backoff. Don't spawn a competing run in that case.
            let superseded = stopped
                || self.queued_message_service.has_queued(ctx.session.id)
                || self.has_newer_coding_agent(ctx).await
                || ExecutionProcess::has_running_coding_agent_for_session(
                    &self.db.pool,
                    ctx.session.id,
                )
                .await
                .unwrap_or(true);
            if superseded {
                tracing::info!(
                    "Skipping auto-continue for session {}: superseded during backoff",
                    ctx.session.id
                );
            } else {
                match self.start_auto_continue(ctx, &start_guard).await {
                    Ok(_) => run.already_finalized = true,
                    Err(e) => tracing::error!(
                        "Failed to start auto-continue for session {}: {e}",
                        ctx.session.id
                    ),
                }
            }
        }

        // This run is settled; whoever settles last hands the queue on.
        drop(activity);
        let queue = self
            .settle_queue(ctx, &run, stop_requested, &start_guard)
            .await;
        drop(start_guard);
        // A queued message that started or is still waiting continues the
        // session, so its run is not complete yet.
        let continues = queue != QueueOutcome::Empty;

        if !run.notify
            || !run_ends_chain(
                run.already_finalized,
                run.next_action_skipped,
                self.should_finalize(ctx),
            )
        {
            return;
        }

        if !continues && !stopped {
            self.finalize_task(ctx).await;
        }

        let has_chained_follow_up = ctx
            .execution_process
            .executor_action()
            .ok()
            .and_then(|action| action.next_action())
            .is_some();
        let should_mark_turn_unseen = matches!(
            ctx.execution_process.run_reason,
            ExecutionProcessRunReason::CodingAgent
        ) && !has_chained_follow_up
            && !run.next_action_skipped
            && !continues;

        if should_mark_turn_unseen
            && let Err(e) = CodingAgentTurn::mark_unseen_by_execution_process_id(
                &self.db.pool,
                ctx.execution_process.id,
            )
            .await
        {
            tracing::warn!(
                "Failed to mark coding agent turn unseen for execution {}: {}",
                ctx.execution_process.id,
                e
            );
        }
    }

    /// Start, discard or keep the session's queued message once `ctx`'s run
    /// has settled. `stop_requested` is set if Stop flagged the run.
    async fn settle_queue(
        &self,
        ctx: &ExecutionContext,
        run: &RunOutcome,
        stop_requested: bool,
        start_guard: &tokio::sync::OwnedMutexGuard<()>,
    ) -> QueueOutcome {
        let session_id = ctx.session.id;
        if !self.queued_message_service.has_queued(session_id) {
            return QueueOutcome::Empty;
        }
        let is_agent = ctx.execution_process.run_reason == ExecutionProcessRunReason::CodingAgent;
        let status = &ctx.execution_process.status;
        let superseded = is_agent && self.has_newer_coding_agent(ctx).await;
        let facts = QueueFacts {
            superseded,
            // A retryable stall or a requested restart is a transient
            // interruption: the queued message still runs, resuming the session.
            failed: !stop_requested
                && ((is_agent
                    && *status == ExecutionProcessStatus::Failed
                    && !run.ended_in_retryable_stall
                    && !run.restart_requested)
                    || *status == ExecutionProcessStatus::Killed),
            idle: self.session_is_idle(session_id).await,
        };
        match queue_step(&facts) {
            QueueStep::Keep => {
                if let Some(agent_session_id) = &run.restart_session
                    && !superseded
                {
                    self.pending_restart_sessions.lock().unwrap().insert(
                        session_id,
                        (ctx.execution_process.id, agent_session_id.clone()),
                    );
                }
                QueueOutcome::Pending
            }
            QueueStep::Discard => {
                tracing::info!(
                    "Discarding queued message for session {}: execution {} ended {:?}",
                    session_id,
                    ctx.execution_process.id,
                    status
                );
                self.queued_message_service.take_queued(session_id);
                self.pending_restart_sessions
                    .lock()
                    .unwrap()
                    .remove(&session_id);
                QueueOutcome::Empty
            }
            QueueStep::Start => {
                let restart_session = match &run.restart_session {
                    Some(id) if !superseded => Some(id.clone()),
                    _ => self.pending_restart_session(session_id).await,
                };
                match self
                    .start_queued_message_locked(
                        &ctx.workspace,
                        &ctx.session,
                        restart_session.as_deref(),
                        start_guard,
                    )
                    .await
                {
                    Ok(Some(_)) => QueueOutcome::Started,
                    Ok(None) => QueueOutcome::Empty,
                    Err(e) => {
                        tracing::error!(
                            "Failed to start queued follow-up for session {}; it stays queued: {}",
                            session_id,
                            e
                        );
                        QueueOutcome::Pending
                    }
                }
            }
        }
    }

    /// The agent session recorded for the queued message by an agent that
    /// asked to be restarted, if that agent is still the session's latest.
    async fn pending_restart_session(&self, session_id: Uuid) -> Option<String> {
        let (exec_id, agent_session_id) = self
            .pending_restart_sessions
            .lock()
            .unwrap()
            .get(&session_id)
            .cloned()?;
        let latest = ExecutionProcess::find_by_session_id(&self.db.pool, session_id, false)
            .await
            .ok()?
            .into_iter()
            .filter(|p| p.run_reason == ExecutionProcessRunReason::CodingAgent)
            .max_by_key(|p| p.created_at)?;
        (latest.id == exec_id).then_some(agent_session_id)
    }

    /// Settle a run whose context could not be loaded: start the queued
    /// message if the session is otherwise idle, so it isn't stranded.
    async fn settle_without_context(&self, activity: ActivityGuard) {
        let session_id = activity.session_id();
        let start_guard = self.session_start_locks.lock(session_id).await;
        let stop_requested = activity.is_stopped();
        drop(activity);
        if stop_requested
            || !self.queued_message_service.has_queued(session_id)
            || !self.session_is_idle(session_id).await
        {
            return;
        }
        let Ok(Some(session)) = Session::find_by_id(&self.db.pool, session_id).await else {
            return;
        };
        let Ok(Some(workspace)) = Workspace::find_by_id(&self.db.pool, session.workspace_id).await
        else {
            return;
        };
        let restart_session = self.pending_restart_session(session_id).await;
        if let Err(e) = self
            .start_queued_message_locked(
                &workspace,
                &session,
                restart_session.as_deref(),
                &start_guard,
            )
            .await
        {
            tracing::error!(
                "Failed to start queued follow-up for session {}; it stays queued: {}",
                session_id,
                e
            );
        }
    }

    /// Whether a coding agent started in the session after `ctx`'s.
    async fn has_newer_coding_agent(&self, ctx: &ExecutionContext) -> bool {
        match ExecutionProcess::find_by_session_id(&self.db.pool, ctx.session.id, false).await {
            Ok(processes) => processes.iter().any(|p| {
                p.id != ctx.execution_process.id
                    && p.run_reason == ExecutionProcessRunReason::CodingAgent
                    && p.created_at >= ctx.execution_process.created_at
            }),
            // Can't tell: leave the queue to the newer run, if any.
            Err(_) => true,
        }
    }

    /// No process in the session runs or has yet to settle. The caller holds
    /// the session's start lock.
    async fn session_is_idle(&self, session_id: Uuid) -> bool {
        self.session_activity.is_idle(session_id)
            && !ExecutionProcess::has_running_non_dev_server_processes_for_session(
                &self.db.pool,
                session_id,
            )
            .await
            .unwrap_or(true)
    }

    /// Start the session's queued message, if any, and dequeue it once
    /// started. On failure it stays queued. The caller holds the session's
    /// start lock, so nothing can queue, cancel or start in between.
    async fn start_queued_message_locked(
        &self,
        workspace: &Workspace,
        session: &Session,
        restart_session_id: Option<&str>,
        start_guard: &tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<Option<ExecutionProcess>, ContainerError> {
        let Some(queued) = self.queued_message_service.get_queued(session.id) else {
            return Ok(None);
        };
        tracing::info!("Starting queued follow-up for session {}", session.id);
        let process = self
            .start_queued_follow_up(
                workspace,
                session,
                &queued.data,
                restart_session_id,
                start_guard,
            )
            .await?;
        // Draft first: draft edits are refused while a message is queued.
        if let Err(e) =
            Scratch::delete(&self.db.pool, session.id, &ScratchType::DraftFollowUp).await
        {
            tracing::warn!(
                "Failed to delete scratch after consuming queued message: {}",
                e
            );
        }
        self.queued_message_service.take_queued(session.id);
        self.pending_restart_sessions
            .lock()
            .unwrap()
            .remove(&session.id);
        Ok(Some(process))
    }

    /// Start a follow-up execution from a queued message
    async fn start_queued_follow_up(
        &self,
        workspace: &Workspace,
        session: &Session,
        queued_data: &DraftFollowUpData,
        restart_session_id: Option<&str>,
        _start_guard: &tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<ExecutionProcess, ContainerError> {
        let executor_profile_id = queued_data.executor_config.profile_id();

        // Validate executor matches session if session has prior executions
        let expected_executor: Option<String> =
            ExecutionProcess::latest_executor_profile_for_session(&self.db.pool, session.id)
                .await?
                .map(|profile| profile.executor.to_string())
                .or_else(|| session.executor.clone());

        if let Some(expected) = expected_executor {
            let actual = executor_profile_id.executor.to_string();
            if expected != actual {
                return Err(SessionError::ExecutorMismatch { expected, actual }.into());
            }
        }

        if session.executor.is_none() {
            Session::update_executor(
                &self.db.pool,
                session.id,
                &executor_profile_id.executor.to_string(),
            )
            .await?;
        }

        // The restart signal is authoritative even before SessionStart has
        // reached database persistence. Only ordinary queued runs need a lookup.
        let agent_session_id = match restart_session_id {
            Some(session_id) => Some(session_id.to_owned()),
            None => CodingAgentTurn::find_latest_session_info(&self.db.pool, session.id)
                .await?
                .map(|info| info.session_id),
        };

        let repos = WorkspaceRepo::find_repos_for_workspace(&self.db.pool, workspace.id).await?;
        let cleanup_action = self.cleanup_actions_for_repos(&repos);

        let working_dir = session
            .agent_working_dir
            .as_ref()
            .filter(|dir| !dir.is_empty())
            .cloned();

        let action_type = queued_follow_up_action(queued_data, agent_session_id, working_dir);

        let action = ExecutorAction::new(action_type, cleanup_action.map(Box::new));

        self.start_execution_locked(
            workspace,
            session,
            &action,
            &ExecutionProcessRunReason::CodingAgent,
        )
        .await
    }

    /// Resume a session after a transient Claude API stall by replaying the
    /// interrupted run's own executor config with the fixed continue prompt.
    async fn start_auto_continue(
        &self,
        ctx: &ExecutionContext,
        start_guard: &tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<ExecutionProcess, ContainerError> {
        // AUTO_CONTINUE_PROMPT is the shared module-level const — the counter reads
        // it to identify prior auto-continues, so both must use the exact same
        // string. Do NOT redefine it locally.
        let latest_session_info =
            CodingAgentTurn::find_latest_session_info(&self.db.pool, ctx.session.id).await?;
        let Some(info) = latest_session_info else {
            return Err(ContainerError::Other(anyhow!(
                "cannot auto-continue: no prior session info for session {}",
                ctx.session.id
            )));
        };
        self.start_resume_follow_up(ctx, AUTO_CONTINUE_PROMPT, info.session_id, start_guard)
            .await
    }

    /// Replace an agent process that stopped answering prompts with a fresh one
    /// resuming `agent_session_id`. Called before the interrupted run is
    /// marked finished, so it is still Running and Stop can cancel the pending
    /// restart. Returns true if the replacement started; the interrupted run is
    /// then already marked failed.
    async fn try_restart_unresponsive_agent(
        &self,
        exec_id: Uuid,
        agent_session_id: String,
    ) -> bool {
        // Stop cancels the interrupted run's token; without one, rely on the
        // status checks below.
        let cancel = self
            .cancellation_tokens
            .read()
            .await
            .get(&exec_id)
            .cloned()
            .unwrap_or_default();
        tokio::select! {
            _ = cancel.cancelled() => {
                tracing::info!("Agent restart for execution {exec_id} cancelled");
                return false;
            }
            _ = tokio::time::sleep(UNRESPONSIVE_AGENT_RESTART_BACKOFF) => {}
        }

        let session_id = match ExecutionProcess::find_by_id(&self.db.pool, exec_id).await {
            Ok(Some(proc)) => proc.session_id,
            Ok(None) => return false,
            Err(e) => {
                tracing::error!("Cannot restart agent for execution {exec_id}: {e}");
                return false;
            }
        };
        // Hold the session's start lock from the eligibility check until the
        // replacement is recorded, so no other start lands in between and
        // workspace-wide stops see either the old run or the replacement.
        let Some(start_guard) = self
            .session_start_locks
            .lock_unless_cancelled(session_id, &cancel)
            .await
        else {
            tracing::info!("Agent restart for execution {exec_id} cancelled");
            return false;
        };

        let ctx = match ExecutionProcess::load_context(&self.db.pool, exec_id).await {
            Ok(ctx) => ctx,
            Err(e) => {
                tracing::error!("Cannot restart agent for execution {exec_id}: {e}");
                return false;
            }
        };
        let session_processes = match ExecutionProcess::find_by_session_id(
            &self.db.pool,
            ctx.session.id,
            false,
        )
        .await
        {
            Ok(processes) => processes,
            Err(e) => {
                tracing::error!("Cannot restart agent for execution {exec_id}: {e}");
                return false;
            }
        };
        if let Err(skip) = check_unresponsive_agent_restart(
            &ctx.execution_process,
            &session_processes,
            self.queued_message_service.has_queued(ctx.session.id),
        ) {
            tracing::info!("Not restarting agent for execution {exec_id}: {skip:?}");
            return false;
        }

        // Finish the interrupted run first, unless a stop got there first, so
        // the session never shows two running agents.
        match ExecutionProcess::mark_failed_if_running(&self.db.pool, exec_id, Some(1)).await {
            Ok(true) if !cancel.is_cancelled() => {}
            Ok(_) => {
                tracing::info!("Agent restart for execution {exec_id} cancelled");
                return false;
            }
            Err(e) => {
                tracing::error!("Cannot restart agent for execution {exec_id}: {e}");
                return false;
            }
        }

        tracing::info!(
            "Restarting unresponsive agent for session {} after execution {exec_id}",
            ctx.session.id
        );
        let replacement = match self
            .start_resume_follow_up(
                &ctx,
                UNRESPONSIVE_AGENT_RESTART_PROMPT,
                agent_session_id,
                &start_guard,
            )
            .await
        {
            Ok(replacement) => replacement,
            Err(e) => {
                tracing::error!(
                    "Failed to restart unresponsive agent for session {}: {e}",
                    ctx.session.id
                );
                return false;
            }
        };
        drop(start_guard);

        // Keep forwarding cancellation for the replacement's entire lifetime,
        // including stops arriving after this handoff has returned.
        if let Some(store) = self.msg_stores.read().await.get(&replacement.id).cloned() {
            let container = self.clone();
            tokio::spawn(async move {
                if cancelled_before_finished(&cancel, &store).await
                    && let Ok(Some(process)) =
                        ExecutionProcess::find_by_id(&container.db.pool, replacement.id).await
                    && process.status == ExecutionProcessStatus::Running
                    && let Err(e) = container
                        .stop_execution(&process, ExecutionProcessStatus::Killed)
                        .await
                {
                    tracing::error!("Failed to stop replacement {}: {e}", replacement.id);
                }
            });
        }
        true
    }

    /// Start a follow-up that resumes `agent_session_id` with `prompt`, using
    /// the interrupted run's own executor config (profile, model, mode,
    /// permissions) and working directory. The caller holds the session's
    /// start lock, typically since checking that the resume is still wanted.
    async fn start_resume_follow_up(
        &self,
        ctx: &ExecutionContext,
        prompt: &str,
        agent_session_id: String,
        _start_guard: &tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<ExecutionProcess, ContainerError> {
        let repos =
            WorkspaceRepo::find_repos_for_workspace(&self.db.pool, ctx.workspace.id).await?;
        let cleanup_action = self.cleanup_actions_for_repos(&repos);

        let action_type = resume_follow_up_action(
            ctx.execution_process.executor_action()?,
            agent_session_id,
            prompt,
        )?;
        let new_action = ExecutorAction::new(action_type, cleanup_action.map(Box::new));

        self.start_execution_locked(
            &ctx.workspace,
            &ctx.session,
            &new_action,
            &ExecutionProcessRunReason::CodingAgent,
        )
        .await
    }
}

fn failure_exit_status() -> std::process::ExitStatus {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        ExitStatusExt::from_raw(256) // Exit code 1 (shifted by 8 bits)
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::ExitStatusExt;
        ExitStatusExt::from_raw(1)
    }
}

#[async_trait]
impl ContainerService for LocalContainerService {
    fn register_pending_merge(
        &self,
        execution_process_id: Uuid,
        pending: services::services::merge_commit::PendingMerge,
    ) {
        let intents = self.merge_intents.clone();
        tokio::spawn(async move {
            intents.write().await.insert(execution_process_id, pending);
        });
    }

    fn msg_stores(&self) -> &Arc<RwLock<HashMap<Uuid, Arc<MsgStore>>>> {
        &self.msg_stores
    }

    fn session_start_locks(&self) -> &SessionStartLocks {
        &self.session_start_locks
    }

    fn db(&self) -> &DBService {
        &self.db
    }

    fn git(&self) -> &GitService {
        &self.git
    }

    fn notification_service(&self) -> &NotificationService {
        &self.notification_service
    }

    async fn touch(&self, workspace: &Workspace) -> Result<(), ContainerError> {
        let now = Instant::now();

        // We debounce touches to avoid excessive database writes, which in SQLites causes DB locks
        let should_debounce = |last_touch: &Instant| -> bool {
            now.duration_since(*last_touch) < WORKSPACE_TOUCH_DEBOUNCE
        };

        // Quick check with read lock
        if self
            .workspace_touch_times
            .read()
            .await
            .get(&workspace.id)
            .is_some_and(should_debounce)
        {
            return Ok(());
        }

        let mut map = self.workspace_touch_times.write().await;
        // Clean up stale entries older than the debounce window, reduce memory usage over time
        map.retain(|_, time| should_debounce(time));
        // check in case another thread has touched already
        if map.get(&workspace.id).is_some_and(should_debounce) {
            return Ok(());
        }
        map.insert(workspace.id, now);
        drop(map);

        Workspace::touch(&self.db.pool, workspace.id).await?;
        Ok(())
    }

    async fn store_db_stream_handle(&self, id: Uuid, handle: JoinHandle<()>) {
        self.add_db_stream_handle(id, handle).await;
    }

    async fn take_db_stream_handle(&self, id: &Uuid) -> Option<JoinHandle<()>> {
        LocalContainerService::take_db_stream_handle(self, id).await
    }

    async fn git_branch_prefix(&self) -> String {
        self.config.read().await.git_branch_prefix.clone()
    }

    fn workspace_to_current_dir(&self, workspace: &Workspace) -> PathBuf {
        PathBuf::from(workspace.container_ref.clone().unwrap_or_default())
    }

    async fn create(&self, workspace: &Workspace) -> Result<ContainerRef, ContainerError> {
        let label = workspace.name.as_deref().unwrap_or("workspace");
        let workspace_dir_name =
            LocalContainerService::dir_name_from_workspace(&workspace.id, label);
        let workspace_dir = WorkspaceManager::get_workspace_base_dir().join(&workspace_dir_name);

        let (repositories, workspace_inputs) = self.workspace_repo_inputs(workspace.id).await?;

        let created_workspace = WorkspaceManager::create_workspace(
            &workspace_dir,
            &workspace_inputs,
            &workspace.branch,
        )
        .await
        .map_err(Self::map_workspace_manager_error)?;

        // Copy project files and images to workspace
        self.copy_files_and_images(&created_workspace.workspace_dir, workspace)
            .await?;

        Self::create_workspace_config_files(&created_workspace.workspace_dir, &repositories)
            .await?;

        Workspace::update_container_ref(
            &self.db.pool,
            workspace.id,
            &created_workspace.workspace_dir.to_string_lossy(),
        )
        .await?;

        Ok(created_workspace
            .workspace_dir
            .to_string_lossy()
            .to_string())
    }

    async fn delete(&self, workspace: &Workspace) -> Result<(), ContainerError> {
        self.try_stop(workspace, true).await;
        self.cleanup_workspace(workspace).await;
        Ok(())
    }

    async fn ensure_container_exists(
        &self,
        workspace: &Workspace,
    ) -> Result<ContainerRef, ContainerError> {
        self.touch(workspace).await?;
        let (repositories, workspace_inputs) = self.workspace_repo_inputs(workspace.id).await?;

        let workspace_dir = if let Some(container_ref) = &workspace.container_ref {
            PathBuf::from(container_ref)
        } else {
            let label = workspace.name.as_deref().unwrap_or("workspace");
            let workspace_dir_name =
                LocalContainerService::dir_name_from_workspace(&workspace.id, label);
            WorkspaceManager::get_workspace_base_dir().join(&workspace_dir_name)
        };

        if workspace.worktree_deleted {
            // The worktrees are gone, so any shell still sitting in one is stale and
            // only serves to pin the directory against recreation.
            self.close_workspace_terminals(workspace.id, &workspace_dir)
                .await;
        }

        WorkspaceManager::ensure_workspace_exists(
            &workspace_dir,
            &workspace_inputs,
            &workspace.branch,
        )
        .await
        .map_err(Self::map_workspace_manager_error)?;

        if workspace.container_ref.is_none() {
            Workspace::update_container_ref(
                &self.db.pool,
                workspace.id,
                &workspace_dir.to_string_lossy(),
            )
            .await?;
        }

        if workspace.worktree_deleted {
            Workspace::clear_worktree_deleted(&self.db.pool, workspace.id).await?;
        }

        // Copy project files and images (fast no-op if already exist)
        self.copy_files_and_images(&workspace_dir, workspace)
            .await?;

        Self::create_workspace_config_files(&workspace_dir, &repositories).await?;

        Ok(workspace_dir.to_string_lossy().to_string())
    }

    async fn is_container_clean(&self, workspace: &Workspace) -> Result<bool, ContainerError> {
        let Some(container_ref) = &workspace.container_ref else {
            return Ok(true);
        };

        let workspace_dir = PathBuf::from(container_ref);
        if !workspace_dir.exists() {
            return Ok(true);
        }

        let repositories =
            WorkspaceRepo::find_repos_for_workspace(&self.db.pool, workspace.id).await?;

        for repo in &repositories {
            let worktree_path = workspace_dir.join(&repo.name);
            if worktree_path.exists() {
                let (uncommitted, untracked) =
                    self.git().get_worktree_change_counts(&worktree_path)?;
                if uncommitted > 0 || untracked > 0 {
                    return Ok(false);
                }
            }
        }

        Ok(true)
    }

    async fn start_execution_inner(
        &self,
        workspace: &Workspace,
        execution_process: &ExecutionProcess,
        executor_action: &ExecutorAction,
    ) -> Result<(), ContainerError> {
        // Get the worktree path
        let container_ref = workspace
            .container_ref
            .as_ref()
            .ok_or(ContainerError::Other(anyhow!(
                "Container ref not found for workspace"
            )))?;
        let current_dir = PathBuf::from(container_ref);

        let approvals_service: Arc<dyn ExecutorApprovalService> =
            match executor_action.base_executor() {
                Some(
                    BaseCodingAgent::Codex
                    | BaseCodingAgent::Copilot
                    | BaseCodingAgent::ClaudeCode
                    | BaseCodingAgent::Gemini
                    | BaseCodingAgent::QwenCode
                    | BaseCodingAgent::KimiCode
                    | BaseCodingAgent::Grok
                    | BaseCodingAgent::Opencode,
                ) => ExecutorApprovalBridge::new(
                    self.approvals.clone(),
                    self.db.clone(),
                    self.notification_service.clone(),
                    execution_process.id,
                ),
                _ => Arc::new(NoopExecutorApprovalService {}),
            };

        let repos = WorkspaceRepo::find_repos_for_workspace(&self.db.pool, workspace.id).await?;
        let repo_names: Vec<String> = repos.iter().map(|r| r.name.clone()).collect();
        let repo_context = RepoContext::new(current_dir.clone(), repo_names);

        let config = self.config.read().await;
        let commit_reminder_enabled = config.commit_reminder_enabled;
        let commit_reminder_prompt = config
            .commit_reminder_prompt
            .clone()
            .unwrap_or_else(|| DEFAULT_COMMIT_REMINDER_PROMPT.to_string());
        drop(config);
        let mut env = ExecutionEnv::new(
            repo_context,
            commit_reminder_enabled,
            commit_reminder_prompt,
        );

        // Always inject workspace/session context
        env.insert("VK_WORKSPACE_ID", workspace.id.to_string());
        env.insert("VK_WORKSPACE_BRANCH", &workspace.branch);

        // Create the child and stream, add to execution tracker with timeout
        let mut spawned = tokio::time::timeout(
            Duration::from_secs(30),
            executor_action.spawn(&current_dir, approvals_service, &env),
        )
        .await
        .map_err(|_| {
            ContainerError::Other(anyhow!(
                "Timeout: process took more than 30 seconds to start"
            ))
        })??;

        if let Err(e) = self
            .track_child_msgs_in_store(execution_process.id, &mut spawned.child)
            .await
        {
            let _ = command::kill_process_group(&mut spawned.child).await;
            return Err(e);
        }

        self.add_child_to_store(execution_process.id, spawned.child)
            .await;

        // Store cancellation token for graceful shutdown
        if let Some(cancel) = spawned.cancel {
            self.add_cancellation_token(execution_process.id, cancel)
                .await;
        }

        // Spawn unified exit monitor: watches OS exit and optional executor signal
        let activity =
            (execution_process.run_reason != ExecutionProcessRunReason::DevServer).then(|| {
                self.session_activity
                    .enter(execution_process.session_id, execution_process.id)
            });
        let hn = self.spawn_exit_monitor(&execution_process.id, spawned.exit_signal, activity);
        self.add_exit_monitor_handle(execution_process.id, hn).await;

        Ok(())
    }

    async fn queue_message(
        &self,
        session: &Session,
        data: DraftFollowUpData,
    ) -> Result<QueueStatus, ContainerError> {
        let workspace = Workspace::find_by_id(&self.db.pool, session.workspace_id)
            .await?
            .ok_or_else(|| ContainerError::Other(anyhow!("Workspace not found")))?;
        let start_guard = self.session_start_locks.lock(session.id).await;
        self.queued_message_service.queue_message(session.id, data);
        // Otherwise the run in progress starts it once it settles.
        if self.session_is_idle(session.id).await
            && let Err(e) = self
                .start_queued_message_locked(&workspace, session, None, &start_guard)
                .await
        {
            tracing::error!(
                "Failed to start queued message for session {}; it stays queued: {}",
                session.id,
                e
            );
        }
        Ok(self.queued_message_service.get_status(session.id))
    }

    async fn cancel_queued_message(&self, session_id: Uuid) -> QueueStatus {
        let _start_guard = self.session_start_locks.lock(session_id).await;
        self.queued_message_service.cancel_queued(session_id);
        self.pending_restart_sessions
            .lock()
            .unwrap()
            .remove(&session_id);
        self.queued_message_service.get_status(session_id)
    }

    async fn queue_status(&self, session_id: Uuid) -> QueueStatus {
        // Waits for a queued message being started, so it is never reported
        // queued once its run is visible.
        let _start_guard = self.session_start_locks.lock(session_id).await;
        self.queued_message_service.get_status(session_id)
    }

    fn on_session_stopping(&self, session_id: Uuid) {
        // Nothing queued runs after Stop, and runs still settling start
        // nothing more.
        self.queued_message_service.cancel_queued(session_id);
        self.pending_restart_sessions
            .lock()
            .unwrap()
            .remove(&session_id);
        self.session_activity.mark_stopped(session_id);
    }

    fn session_is_stopping(&self, session_id: Uuid) -> bool {
        self.session_activity.is_stopping(session_id)
    }

    async fn stop_execution(
        &self,
        execution_process: &ExecutionProcess,
        status: ExecutionProcessStatus,
    ) -> Result<(), ContainerError> {
        let child = self
            .get_child_from_store(&execution_process.id)
            .await
            .ok_or_else(|| {
                ContainerError::Other(anyhow!("Child process not found for execution"))
            })?;
        let exit_code = if status == ExecutionProcessStatus::Completed {
            Some(0)
        } else {
            None
        };

        ExecutionProcess::update_completion(&self.db.pool, execution_process.id, status, exit_code)
            .await?;

        // Try graceful cancellation first, then force kill
        if let Some(cancel) = self.take_cancellation_token(&execution_process.id).await {
            cancel.cancel();

            // Wait for exit monitor to finish gracefully
            if let Some(monitor_handle) = self.take_exit_monitor_handle(&execution_process.id).await
            {
                match tokio::time::timeout(Duration::from_secs(5), monitor_handle).await {
                    Ok(_) => {
                        tracing::debug!("Process {} exited gracefully", execution_process.id);
                    }
                    Err(_) => {
                        tracing::debug!(
                            "Graceful shutdown timed out for process {}, force killing",
                            execution_process.id
                        );
                    }
                }
            }
        }

        {
            let mut child_guard = child.write().await;
            if let Err(e) = command::kill_process_group(&mut child_guard).await {
                tracing::error!(
                    "Failed to stop execution process {}: {}",
                    execution_process.id,
                    e
                );
                return Err(e);
            }
        }
        self.remove_child_from_store(&execution_process.id).await;

        // Mark the process finished in the MsgStore and wait for DB persistence
        let db_stream_handle = self.take_db_stream_handle(&execution_process.id).await;
        if let Some(msg) = self.msg_stores.write().await.remove(&execution_process.id) {
            msg.push_finished();
        }
        if let Some(handle) = db_stream_handle {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }

        tracing::debug!(
            "Execution process {} stopped successfully",
            execution_process.id
        );

        // Record after-head commit OID (best-effort)
        self.update_after_head_commits(execution_process.id).await;

        Ok(())
    }

    async fn stream_diff(
        &self,
        workspace: &Workspace,
        stats_only: bool,
    ) -> Result<futures::stream::BoxStream<'static, Result<LogMsg, std::io::Error>>, ContainerError>
    {
        let workspace_repos =
            WorkspaceRepo::find_by_workspace_id(&self.db.pool, workspace.id).await?;
        let target_branches: HashMap<_, _> = workspace_repos
            .iter()
            .map(|wr| (wr.repo_id, wr.target_branch.clone()))
            .collect();

        let repositories =
            WorkspaceRepo::find_repos_for_workspace(&self.db.pool, workspace.id).await?;

        let mut streams = Vec::new();

        let container_ref = self.ensure_container_exists(workspace).await?;
        let workspace_root = PathBuf::from(container_ref);

        for repo in repositories {
            let worktree_path = workspace_root.join(&repo.name);
            let branch = &workspace.branch;

            let Some(target_branch) = target_branches.get(&repo.id) else {
                tracing::warn!(
                    "Skipping diff stream for repo {}: no target branch configured",
                    repo.name
                );
                continue;
            };

            let base_commit = match self
                .git()
                .get_base_commit(&repo.path, branch, target_branch)
            {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!(
                        "Skipping diff stream for repo {}: failed to get base commit: {}",
                        repo.name,
                        e
                    );
                    continue;
                }
            };

            let stream = self
                .create_live_diff_stream(diff_stream::DiffStreamArgs {
                    git_service: self.git().clone(),
                    db: self.db().clone(),
                    workspace_id: workspace.id,
                    repo_id: repo.id,
                    repo_path: repo.path.clone(),
                    worktree_path: worktree_path.clone(),
                    branch: branch.to_string(),
                    target_branch: target_branch.clone(),
                    base_commit: base_commit.clone(),
                    stats_only,
                    path_prefix: Some(repo.name.clone()),
                })
                .await?;

            streams.push(Box::pin(stream));
        }

        if streams.is_empty() {
            return Ok(Box::pin(futures::stream::empty()));
        }

        // Merge all streams into one
        Ok(Box::pin(futures::stream::select_all(streams)))
    }

    async fn try_commit_changes(&self, ctx: &ExecutionContext) -> Result<bool, ContainerError> {
        if !matches!(
            ctx.execution_process.run_reason,
            ExecutionProcessRunReason::CodingAgent | ExecutionProcessRunReason::CleanupScript,
        ) {
            return Ok(false);
        }

        let message = self.get_commit_message(ctx).await;

        let container_ref = ctx
            .workspace
            .container_ref
            .as_ref()
            .ok_or_else(|| ContainerError::Other(anyhow!("Container reference not found")))?;
        let workspace_root = PathBuf::from(container_ref);

        let repos_with_changes = self.check_repos_for_changes(&workspace_root, &ctx.repos)?;
        if repos_with_changes.is_empty() {
            tracing::debug!("No changes to commit in any repository");
            return Ok(false);
        }

        Ok(self.commit_repos(repos_with_changes, &message))
    }

    /// Copy files from the original project directory to the worktree.
    /// Skips files that already exist at target with same size.
    async fn copy_project_files(
        &self,
        source_dir: &Path,
        target_dir: &Path,
        copy_files: &str,
    ) -> Result<(), ContainerError> {
        let source_dir = source_dir.to_path_buf();
        let target_dir = target_dir.to_path_buf();
        let copy_files = copy_files.to_string();

        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            tokio::task::spawn_blocking(move || {
                copy::copy_project_files_impl(&source_dir, &target_dir, &copy_files)
            }),
        )
        .await
        .map_err(|_| ContainerError::Other(anyhow!("Copy project files timed out after 30s")))?
        .map_err(|e| ContainerError::Other(anyhow!("Copy files task failed: {e}")))?
    }

    async fn kill_all_running_processes(&self) -> Result<(), ContainerError> {
        tracing::info!("Killing all running processes");
        let running_processes = ExecutionProcess::find_running(&self.db.pool).await?;

        tracing::info!(
            "Found {} running processes to kill",
            running_processes.len()
        );

        for process in running_processes {
            tracing::info!(
                "Killing process: id={}, run_reason={:?}",
                process.id,
                process.run_reason
            );
            if let Err(error) = self
                .stop_execution(&process, ExecutionProcessStatus::Killed)
                .await
            {
                tracing::error!(
                    "Failed to cleanly kill running execution process {:?}: {:?}",
                    process,
                    error
                );
            } else {
                tracing::info!("Successfully killed process: id={}", process.id);
            }
        }

        Ok(())
    }
}
fn success_exit_status() -> std::process::ExitStatus {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        ExitStatusExt::from_raw(0)
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::ExitStatusExt;
        ExitStatusExt::from_raw(0)
    }
}

/// Prompt sent when auto-continuing a Claude turn interrupted by a transient
/// API stall. Also the durable marker used to count consecutive auto-continues.
pub(crate) const AUTO_CONTINUE_PROMPT: &str = "Please continue from where you were interrupted.";

/// Forward a stop only while the replacement is alive; release the watcher
/// after its log is finished, and never turn an already completed run into Killed.
async fn cancelled_before_finished(cancel: &CancellationToken, store: &MsgStore) -> bool {
    // Subscribe before checking history so a concurrent Finished cannot fall
    // between the history snapshot and the live subscription.
    let mut events = store.get_receiver();
    if store.is_finished() {
        return false;
    }
    tokio::select! {
        biased;
        _ = async {
            loop {
                match events.recv().await {
                    Ok(LogMsg::Finished) | Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    _ => {}
                }
                if store.is_finished() { break; }
            }
        } => false,
        _ = cancel.cancelled() => !store.is_finished(),
    }
}

fn queued_follow_up_action(
    queued: &DraftFollowUpData,
    session_id: Option<String>,
    working_dir: Option<String>,
) -> ExecutorActionType {
    match session_id {
        Some(session_id) => {
            ExecutorActionType::CodingAgentFollowUpRequest(CodingAgentFollowUpRequest {
                prompt: queued.message.clone(),
                session_id,
                reset_to_message_id: None,
                executor_config: queued.executor_config.clone(),
                working_dir,
            })
        }
        None => ExecutorActionType::CodingAgentInitialRequest(CodingAgentInitialRequest {
            prompt: queued.message.clone(),
            executor_config: queued.executor_config.clone(),
            working_dir,
        }),
    }
}

/// Follow-up that resumes `session_id` with `prompt`, keeping the executor
/// config and working directory of the interrupted coding-agent action.
fn resume_follow_up_action(
    interrupted: &ExecutorAction,
    session_id: String,
    prompt: &str,
) -> Result<ExecutorActionType, ContainerError> {
    let (executor_config, working_dir) = match interrupted.typ() {
        ExecutorActionType::CodingAgentFollowUpRequest(r) => {
            (r.executor_config.clone(), r.working_dir.clone())
        }
        ExecutorActionType::CodingAgentInitialRequest(r) => {
            (r.executor_config.clone(), r.working_dir.clone())
        }
        _ => {
            return Err(ContainerError::Other(anyhow!(
                "cannot resume: last action is not a coding-agent request"
            )));
        }
    };
    Ok(ExecutorActionType::CodingAgentFollowUpRequest(
        CodingAgentFollowUpRequest {
            prompt: prompt.to_string(),
            session_id,
            reset_to_message_id: None,
            executor_config,
            working_dir,
        },
    ))
}

/// True if this process was started to replace an unresponsive agent.
fn is_unresponsive_agent_restart_process(proc: &ExecutionProcess) -> bool {
    proc.executor_action()
        .ok()
        .map(|action| {
            matches!(
                action.typ(),
                ExecutorActionType::CodingAgentFollowUpRequest(req)
                    if is_unresponsive_agent_restart_prompt(&req.prompt)
            )
        })
        .unwrap_or(false)
}

/// Why an unresponsive agent is not restarted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestartSkip {
    NotCodingAgent,
    /// The run was stopped, or otherwise finished, during the pause.
    NoLongerRunning,
    /// The user queued a message, which resumes the session instead.
    FollowUpQueued,
    /// Another coding-agent run started in the session after this one.
    Superseded,
    /// The automatic recovery chain already used its one restart.
    AlreadyRestarted,
}

/// Whether `proc`, whose agent asked to be restarted and has not been marked
/// finished yet, should be replaced. `session_processes` are the session's
/// non-dropped processes, oldest first.
fn check_unresponsive_agent_restart(
    proc: &ExecutionProcess,
    session_processes: &[ExecutionProcess],
    follow_up_queued: bool,
) -> Result<(), RestartSkip> {
    if proc.run_reason != ExecutionProcessRunReason::CodingAgent {
        return Err(RestartSkip::NotCodingAgent);
    }
    if proc.status != ExecutionProcessStatus::Running {
        return Err(RestartSkip::NoLongerRunning);
    }
    if follow_up_queued {
        return Err(RestartSkip::FollowUpQueued);
    }
    let coding_agents = session_processes
        .iter()
        .filter(|p| p.run_reason == ExecutionProcessRunReason::CodingAgent);
    if coding_agents.clone().next_back().map(|p| p.id) != Some(proc.id)
        || coding_agents
            .clone()
            .any(|p| p.id != proc.id && p.status == ExecutionProcessStatus::Running)
    {
        return Err(RestartSkip::Superseded);
    }
    // Walk back through the automatic runs that led here; the chain ends at
    // the last run the user started.
    for p in coding_agents.rev() {
        if is_unresponsive_agent_restart_process(p) {
            return Err(RestartSkip::AlreadyRestarted);
        }
        if !is_auto_continue_process(p) {
            break;
        }
    }
    Ok(())
}

/// True if this process is an auto-continue follow-up (its executor action is a
/// coding-agent follow-up carrying the `AUTO_CONTINUE_PROMPT` sentinel).
fn is_auto_continue_process(proc: &ExecutionProcess) -> bool {
    proc.executor_action()
        .ok()
        .map(|action| {
            matches!(
                action.typ(),
                ExecutorActionType::CodingAgentFollowUpRequest(req)
                    if req.prompt == AUTO_CONTINUE_PROMPT
            )
        })
        .unwrap_or(false)
}

/// True if the most recent error entry in the history is a retryable API error.
/// Scans newest-first; the first `ErrorMessage` entry encountered decides the
/// terminal outcome (a later fatal error correctly overrides an earlier stall).
fn history_has_retryable_stall(history: &[LogMsg]) -> bool {
    for msg in history.iter().rev() {
        if let LogMsg::JsonPatch(patch) = msg
            && let Some((_, entry)) = extract_normalized_entry_from_patch(patch)
            && let NormalizedEntryType::ErrorMessage { error_type } = &entry.entry_type
        {
            return matches!(error_type, NormalizedEntryError::RetryableApiError);
        }
    }
    false
}

#[cfg(test)]
mod retryable_stall_tests {
    use super::*;

    #[test]
    fn detects_retryable_stall_in_history() {
        use executors::logs::{
            NormalizedEntry, NormalizedEntryError, NormalizedEntryType, utils::ConversationPatch,
        };
        let entry = NormalizedEntry {
            timestamp: None,
            entry_type: NormalizedEntryType::ErrorMessage {
                error_type: NormalizedEntryError::RetryableApiError,
            },
            content: "API Error: Response stalled mid-stream.".to_string(),
            metadata: None,
        };
        let patch = ConversationPatch::add_normalized_entry(0, entry);
        let history = vec![LogMsg::JsonPatch(patch)];
        assert!(history_has_retryable_stall(&history));
    }

    #[test]
    fn no_retryable_stall_in_empty_history() {
        assert!(!history_has_retryable_stall(&[]));
    }

    #[test]
    fn later_fatal_error_overrides_earlier_retryable_stall() {
        use executors::logs::{
            NormalizedEntry, NormalizedEntryError, NormalizedEntryType, utils::ConversationPatch,
        };
        // older: retryable stall; newer: fatal error -> most recent decides -> false
        let retryable = NormalizedEntry {
            timestamp: None,
            entry_type: NormalizedEntryType::ErrorMessage {
                error_type: NormalizedEntryError::RetryableApiError,
            },
            content: "API Error: Response stalled mid-stream.".to_string(),
            metadata: None,
        };
        let fatal = NormalizedEntry {
            timestamp: None,
            entry_type: NormalizedEntryType::ErrorMessage {
                error_type: NormalizedEntryError::Other,
            },
            content: "API Error: fatal, non-retryable.".to_string(),
            metadata: None,
        };
        let history = vec![
            LogMsg::JsonPatch(ConversationPatch::add_normalized_entry(0, retryable)),
            LogMsg::JsonPatch(ConversationPatch::add_normalized_entry(1, fatal)),
        ];
        assert!(!history_has_retryable_stall(&history));
    }

    #[test]
    fn cap_allows_three_then_blocks_fourth() {
        // `attempts_so_far` = auto-continues already spawned in this chain,
        // including the just-failed one when it is itself an auto-continue.
        // Original stall: 0 prior → allowed (spawns #1).
        assert!(under_retry_cap(0));
        // After #1 failed: 1 → allowed (spawns #2).
        assert!(under_retry_cap(1));
        // After #2 failed: 2 → allowed (spawns #3).
        assert!(under_retry_cap(2));
        // After #3 failed: 3 → BLOCKED (must NOT spawn a 4th).
        assert!(!under_retry_cap(3));
        assert!(!under_retry_cap(4));
    }
}

#[cfg(test)]
mod unresponsive_agent_restart_tests {
    use executors::profile::ExecutorConfig;

    use super::*;

    const USER_PROMPT: &str = "analyze the file";

    fn kimi_config() -> ExecutorConfig {
        ExecutorConfig {
            variant: Some("PLAN".into()),
            model_id: Some("kimi-k2".into()),
            agent_id: Some("code".into()),
            reasoning_id: Some("high".into()),
            permission_policy: Some(executors::model_selector::PermissionPolicy::Supervised),
            ..ExecutorConfig::new(BaseCodingAgent::KimiCode)
        }
    }

    fn follow_up(prompt: &str) -> ExecutorAction {
        ExecutorAction::new(
            ExecutorActionType::CodingAgentFollowUpRequest(CodingAgentFollowUpRequest {
                prompt: prompt.into(),
                session_id: "earlier-session".into(),
                reset_to_message_id: Some("checkpoint".into()),
                executor_config: kimi_config(),
                working_dir: Some("app".into()),
            }),
            None,
        )
    }

    fn process(
        action: ExecutorAction,
        run_reason: ExecutionProcessRunReason,
        status: ExecutionProcessStatus,
    ) -> ExecutionProcess {
        // Built through serde: this crate does not depend on sqlx or chrono.
        let now = "2026-01-01T00:00:00Z";
        serde_json::from_value(json!({
            "id": Uuid::new_v4(),
            "session_id": Uuid::new_v4(),
            "run_reason": run_reason,
            "executor_action": action,
            "status": status,
            "exit_code": null,
            "dropped": false,
            "started_at": now,
            "completed_at": null,
            "created_at": now,
            "updated_at": now,
        }))
        .unwrap()
    }

    fn agent(prompt: &str, status: ExecutionProcessStatus) -> ExecutionProcess {
        process(
            follow_up(prompt),
            ExecutionProcessRunReason::CodingAgent,
            status,
        )
    }

    /// The run whose agent asked to be restarted; not yet marked finished.
    fn interrupted(prompt: &str) -> ExecutionProcess {
        agent(prompt, ExecutionProcessStatus::Running)
    }

    fn earlier_user_turn() -> ExecutionProcess {
        agent("earlier request", ExecutionProcessStatus::Completed)
    }

    fn check(proc: &ExecutionProcess, earlier: &[ExecutionProcess]) -> Result<(), RestartSkip> {
        let mut session = earlier.to_vec();
        session.push(proc.clone());
        check_unresponsive_agent_restart(proc, &session, false)
    }

    #[test]
    fn restarts_latest_running_agent_that_requested_it() {
        let proc = interrupted(USER_PROMPT);
        assert_eq!(check(&proc, &[earlier_user_turn()]), Ok(()));
    }

    #[test]
    fn stop_during_pause_prevents_restart() {
        // Stop marks the interrupted run killed while the restart is pending.
        for status in [
            ExecutionProcessStatus::Killed,
            ExecutionProcessStatus::Completed,
            ExecutionProcessStatus::Failed,
        ] {
            let proc = agent(USER_PROMPT, status.clone());
            assert_eq!(
                check(&proc, &[]),
                Err(RestartSkip::NoLongerRunning),
                "{status:?}"
            );
        }
    }

    #[test]
    fn queued_user_message_takes_precedence() {
        let proc = interrupted(USER_PROMPT);
        assert_eq!(
            check_unresponsive_agent_restart(&proc, std::slice::from_ref(&proc), true),
            Err(RestartSkip::FollowUpQueued)
        );
    }

    #[test]
    fn newer_user_follow_up_supersedes_restart() {
        let proc = interrupted(USER_PROMPT);
        // A follow-up that started, or even finished, during the pause.
        for newer_status in [
            ExecutionProcessStatus::Running,
            ExecutionProcessStatus::Completed,
        ] {
            let session = vec![
                earlier_user_turn(),
                proc.clone(),
                agent("user follow-up", newer_status),
            ];
            assert_eq!(
                check_unresponsive_agent_restart(&proc, &session, false),
                Err(RestartSkip::Superseded)
            );
        }
        // Another agent still running in the session, whatever its order.
        let other = agent("parallel", ExecutionProcessStatus::Running);
        assert_eq!(check(&proc, &[other]), Err(RestartSkip::Superseded));
    }

    #[test]
    fn dropped_interrupted_run_is_not_restarted() {
        // A reset during the pause drops the run from the session listing.
        let proc = interrupted(USER_PROMPT);
        assert_eq!(
            check_unresponsive_agent_restart(&proc, &[earlier_user_turn()], false),
            Err(RestartSkip::Superseded)
        );
    }

    #[test]
    fn restart_happens_at_most_once() {
        // The replacement process itself asking again ends the chain.
        let restarted = interrupted(&format!("{UNRESPONSIVE_AGENT_RESTART_PROMPT} suffix"));
        assert!(is_unresponsive_agent_restart_process(&restarted));
        assert_eq!(
            check(&restarted, &[earlier_user_turn()]),
            Err(RestartSkip::AlreadyRestarted)
        );
    }

    #[test]
    fn restart_limit_survives_auto_continue_descendants() {
        let restart = agent(
            UNRESPONSIVE_AGENT_RESTART_PROMPT,
            ExecutionProcessStatus::Failed,
        );
        let auto_continue = agent(AUTO_CONTINUE_PROMPT, ExecutionProcessStatus::Failed);
        let proc = interrupted(AUTO_CONTINUE_PROMPT);
        assert_eq!(
            check(&proc, &[earlier_user_turn(), restart, auto_continue]),
            Err(RestartSkip::AlreadyRestarted)
        );
    }

    #[test]
    fn new_user_turn_gets_a_fresh_restart() {
        let restart = agent(
            UNRESPONSIVE_AGENT_RESTART_PROMPT,
            ExecutionProcessStatus::Completed,
        );
        let proc = interrupted("next user request");
        assert_eq!(check(&proc, &[earlier_user_turn(), restart]), Ok(()));
    }

    #[test]
    fn non_agent_runs_do_not_restart() {
        let proc = process(
            follow_up(USER_PROMPT),
            ExecutionProcessRunReason::MergeCommitMessage,
            ExecutionProcessStatus::Running,
        );
        assert_eq!(check(&proc, &[]), Err(RestartSkip::NotCodingAgent));
    }

    #[test]
    fn restart_resumes_given_session_with_same_settings_and_diagnostic_prompt() {
        let typ = resume_follow_up_action(
            &follow_up(USER_PROMPT),
            "interrupted-display-session".into(),
            UNRESPONSIVE_AGENT_RESTART_PROMPT,
        )
        .unwrap();

        let ExecutorActionType::CodingAgentFollowUpRequest(req) = typ else {
            panic!("restart must be a follow-up");
        };
        assert_eq!(req.session_id, "interrupted-display-session");
        // Only the diagnostic prompt is sent; the original is never replayed.
        assert_eq!(req.prompt, UNRESPONSIVE_AGENT_RESTART_PROMPT);
        assert!(!req.prompt.contains(USER_PROMPT));
        // Resume from the session head, not an older checkpoint.
        assert_eq!(req.reset_to_message_id, None);
        assert_eq!(req.executor_config, kimi_config());
        // The interrupted run's directory, not the session's current one.
        assert_eq!(req.working_dir.as_deref(), Some("app"));
    }

    #[test]
    fn resume_keeps_initial_request_settings() {
        let action = ExecutorAction::new(
            ExecutorActionType::CodingAgentInitialRequest(CodingAgentInitialRequest {
                prompt: USER_PROMPT.into(),
                executor_config: kimi_config(),
                working_dir: Some("packages/api".into()),
            }),
            None,
        );
        let ExecutorActionType::CodingAgentFollowUpRequest(req) = resume_follow_up_action(
            &action,
            "first-session".into(),
            UNRESPONSIVE_AGENT_RESTART_PROMPT,
        )
        .unwrap() else {
            panic!("restart must be a follow-up");
        };
        assert_eq!(req.session_id, "first-session");
        assert_eq!(req.executor_config, kimi_config());
        assert_eq!(req.working_dir.as_deref(), Some("packages/api"));
    }
}

#[cfg(test)]
mod queue_step_tests {
    use super::*;

    fn step(superseded: bool, failed: bool, idle: bool) -> QueueStep {
        queue_step(&QueueFacts {
            superseded,
            failed,
            idle,
        })
    }

    #[test]
    fn last_run_to_settle_starts_the_message() {
        assert_eq!(step(false, false, true), QueueStep::Start);
    }

    #[test]
    fn busy_session_keeps_it_for_the_last_run() {
        assert_eq!(step(false, false, false), QueueStep::Keep);
        assert_eq!(step(true, false, false), QueueStep::Keep);
    }

    #[test]
    fn failed_latest_agent_discards_it_even_while_others_run() {
        assert_eq!(step(false, true, true), QueueStep::Discard);
        assert_eq!(step(false, true, false), QueueStep::Discard);
    }

    #[test]
    fn superseded_run_cannot_discard_it() {
        assert_eq!(step(true, true, false), QueueStep::Keep);
    }

    #[test]
    fn superseded_run_settling_last_still_starts_it() {
        // Otherwise nothing is left to start it once the newer run settled.
        assert_eq!(step(true, false, true), QueueStep::Start);
        assert_eq!(step(true, true, true), QueueStep::Start);
    }
}

#[cfg(test)]
mod run_ends_chain_tests {
    use super::*;

    #[test]
    fn run_without_changes_ends_chain() {
        // Regardless of whether a cleanup script was configured.
        assert!(run_ends_chain(false, true, true));
        assert!(run_ends_chain(false, true, false));
    }

    #[test]
    fn pending_next_action_or_replacement_keeps_chain_open() {
        assert!(!run_ends_chain(false, false, false));
        assert!(!run_ends_chain(true, false, true));
    }
}

#[cfg(test)]
mod recovery_handoff_tests {
    use super::*;

    #[tokio::test]
    async fn cancellation_remains_linked_after_handoff() {
        let cancel = CancellationToken::new();
        let store = Arc::new(MsgStore::new());
        let watcher = {
            let cancel = cancel.clone();
            let store = store.clone();
            tokio::spawn(async move { cancelled_before_finished(&cancel, &store).await })
        };
        tokio::task::yield_now().await;
        cancel.cancel();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), watcher)
                .await
                .unwrap()
                .unwrap()
        );
    }

    #[tokio::test]
    async fn completed_replacement_releases_watcher_without_forwarding_stop() {
        let cancel = CancellationToken::new();
        let store = MsgStore::new();
        store.push_finished();
        cancel.cancel();
        assert!(!cancelled_before_finished(&cancel, &store).await);
    }

    #[tokio::test]
    async fn normal_completion_releases_live_watcher() {
        let cancel = CancellationToken::new();
        let store = Arc::new(MsgStore::new());
        let watcher = {
            let store = store.clone();
            tokio::spawn(async move { cancelled_before_finished(&cancel, &store).await })
        };
        tokio::task::yield_now().await;
        store.push_finished();
        assert!(
            !tokio::time::timeout(Duration::from_secs(1), watcher)
                .await
                .unwrap()
                .unwrap()
        );
    }

    #[test]
    fn queued_recovery_keeps_exact_session_and_user_request() {
        let queued: DraftFollowUpData = serde_json::from_value(serde_json::json!({
            "message": "Report existing results", "executor_config": {"executor": "KIMI_CODE", "variant": "DEFAULT"}
        })).unwrap();
        let ExecutorActionType::CodingAgentFollowUpRequest(request) = queued_follow_up_action(
            &queued,
            Some("exact-unpersisted-session".into()),
            Some("repo".into()),
        ) else {
            panic!("must resume instead of starting a new session")
        };
        assert_eq!(request.session_id, "exact-unpersisted-session");
        assert_eq!(request.prompt, queued.message);
        assert_eq!(request.executor_config, queued.executor_config);
        assert_eq!(request.working_dir.as_deref(), Some("repo"));
    }
}
