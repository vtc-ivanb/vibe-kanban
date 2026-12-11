use std::{path::Path, sync::Arc};

use agent_client_protocol::v1::schema as proto;
use async_trait::async_trait;
use derivative::Derivative;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use ts_rs::TS;
use workspace_utils::msg_store::MsgStore;

use crate::{
    approvals::ExecutorApprovalService,
    command::{CmdOverrides, CommandBuildError, CommandBuilder, apply_overrides},
    env::{ExecutionEnv, RepoContext},
    executor_discovery::ExecutorDiscoveredOptions,
    executors::{
        AppendPrompt, AvailabilityInfo, BaseCodingAgent, ExecutorError, SpawnedChild,
        StandardCodingAgentExecutor, acp::AcpSessionDefaults, gemini::AcpAgentHarness,
    },
    logs::utils::patch,
    model_selector::{ModelInfo, ModelSelectorConfig, PermissionPolicy, ReasoningOption},
    profile::ExecutorConfig,
};

/// Qwen Code's id for the thought-level select, the option that carries the
/// reasoning effort tiers.
const REASONING_EFFORT_CONFIG_ID: &str = "reasoning_effort";

/// Qwen Code's id for the model select. The current protocol reports models as
/// a session option rather than a dedicated field.
const MODEL_CONFIG_ID: &str = "model";

#[derive(Derivative, Clone, Serialize, Deserialize, TS, JsonSchema)]
#[derivative(Debug, PartialEq)]
pub struct QwenCode {
    #[serde(default)]
    pub append_prompt: AppendPrompt,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "mode")]
    pub agent: Option<String>,
    /// Reasoning effort for the session, sent once the session exists because
    /// Qwen Code has no command-line flag for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Ask for Qwen's plan mode. Selected automatically when the executor's
    /// permission policy is `Plan`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_mode: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yolo: Option<bool>,
    #[serde(flatten)]
    pub cmd: CmdOverrides,
    #[serde(skip)]
    #[ts(skip)]
    #[derivative(Debug = "ignore", PartialEq = "ignore")]
    pub approvals: Option<Arc<dyn ExecutorApprovalService>>,
}

impl QwenCode {
    fn build_command_builder(&self) -> Result<CommandBuilder, CommandBuildError> {
        let mut builder = CommandBuilder::new("npx -y @qwen-code/qwen-code@0.27.3");

        if let Some(model) = &self.model {
            builder = builder.extend_params(["--model", cli_model_id(model)]);
        }

        if self.yolo.unwrap_or(false) {
            builder = builder.extend_params(["--yolo"]);
        }
        builder = builder.extend_params(["--acp"]);
        apply_overrides(builder, &self.cmd)
    }

    /// The ACP mode that expresses this profile's permission policy.
    ///
    /// Qwen's modes are its approval modes, so the policy maps onto one
    /// directly. An explicit `agent`/`mode` in the profile wins; `--yolo`
    /// already selects the permissive mode on the command line.
    fn session_mode(&self) -> Option<String> {
        if let Some(agent) = &self.agent {
            return Some(agent.clone());
        }
        if self.plan_mode.unwrap_or(false) {
            return Some("plan".to_string());
        }
        if self.yolo.unwrap_or(false) {
            return None;
        }
        Some("default".to_string())
    }

    fn permission_policy(&self) -> PermissionPolicy {
        if self.plan_mode.unwrap_or(false) {
            PermissionPolicy::Plan
        } else if self.yolo.unwrap_or(false) {
            PermissionPolicy::Auto
        } else {
            PermissionPolicy::Supervised
        }
    }

    /// Everything that decides what the CLI reports about itself, including
    /// the settings file its model list comes from.
    fn discovery_cache_key(&self) -> String {
        let settings_modified = dirs::home_dir()
            .map(|home| home.join(".qwen").join("settings.json"))
            .and_then(|path| std::fs::metadata(path).ok())
            .and_then(|metadata| metadata.modified().ok())
            .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|elapsed| elapsed.as_millis());

        serde_json::to_string(&(
            &self.cmd,
            &self.model,
            &self.agent,
            &self.yolo,
            self.plan_mode,
            settings_modified,
        ))
        .unwrap_or_default()
    }
}

/// Qwen's `--model` only accepts the bare model id; the provider-qualified
/// `model(provider)` form it reports over ACP is silently ignored there and
/// the session falls back to the first model. The ACP-side model selection
/// still gets the qualified id.
fn cli_model_id(model: &str) -> &str {
    match model.rsplit_once('(') {
        Some((base, suffix)) if suffix.ends_with(')') && !base.is_empty() => base,
        _ => model,
    }
}

fn default_permissions() -> Vec<PermissionPolicy> {
    vec![PermissionPolicy::Auto, PermissionPolicy::Supervised]
}

fn session_defaults_permissions(defaults: &AcpSessionDefaults) -> Vec<PermissionPolicy> {
    let mut permissions = default_permissions();
    if has_plan_mode(defaults) {
        permissions.push(PermissionPolicy::Plan);
    }
    permissions
}

fn has_plan_mode(defaults: &AcpSessionDefaults) -> bool {
    defaults.modes.as_ref().is_some_and(|modes| {
        modes
            .available_modes
            .iter()
            .any(|mode| mode.id.to_string() == "plan")
    })
}

fn reasoning_options_from_defaults(defaults: &AcpSessionDefaults) -> Vec<ReasoningOption> {
    let Some(option) = defaults.config_options.iter().find(|option| {
        option.category == Some(proto::SessionConfigOptionCategory::ThoughtLevel)
            || option.id.to_string() == REASONING_EFFORT_CONFIG_ID
    }) else {
        return Vec::new();
    };

    let proto::SessionConfigKind::Select(select) = &option.kind else {
        return Vec::new();
    };

    let current = select.current_value.to_string();
    select_entries(select)
        .into_iter()
        .map(|entry| ReasoningOption {
            id: entry.value.to_string(),
            label: entry.name.clone(),
            is_default: entry.value.to_string() == current,
        })
        .collect()
}

fn model_option(defaults: &AcpSessionDefaults) -> Option<&proto::SessionConfigOption> {
    defaults.config_options.iter().find(|option| {
        option.category == Some(proto::SessionConfigOptionCategory::Model)
            || option.id.to_string() == MODEL_CONFIG_ID
    })
}

fn select_entries(select: &proto::SessionConfigSelect) -> Vec<&proto::SessionConfigSelectOption> {
    match &select.options {
        proto::SessionConfigSelectOptions::Ungrouped(options) => options.iter().collect(),
        proto::SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .flat_map(|group| group.options.iter())
            .collect(),
        _ => Vec::new(),
    }
}

/// Provider plans label every model with the same long prefix (the plan's
/// name), which makes the dropdown hard to scan. Drop the shared leading
/// words, cutting at a word boundary so no name is truncated mid-word.
fn strip_shared_name_prefix(models: &mut [ModelInfo]) {
    if models.len() < 2 {
        return;
    }
    let mut prefix_len = models[0].name.len();
    for model in &models[1..] {
        prefix_len = models[0]
            .name
            .char_indices()
            .zip(model.name.chars())
            .take_while(|((_, a), b)| a == b)
            .last()
            .map(|((i, c), _)| i + c.len_utf8())
            .unwrap_or(0)
            .min(prefix_len);
    }
    let Some(cut) = models[0].name[..prefix_len].rfind(' ').map(|i| i + 1) else {
        return;
    };
    if models
        .iter()
        .any(|model| model.name[cut..].trim().is_empty())
    {
        return;
    }
    for model in models {
        model.name = model.name[cut..].trim_start().to_string();
    }
}

fn model_selector_from_defaults(defaults: &AcpSessionDefaults) -> ModelSelectorConfig {
    // Qwen reports tiers for the model it would start with, and only the
    // session can tell which model that is. Offering them for every model
    // keeps the selector usable; a tier the chosen model lacks is rejected
    // when the session is configured, leaving it on its own default.
    let reasoning_options = reasoning_options_from_defaults(defaults);

    let (mut models, default_model) = match model_option(defaults)
        .map(|option| &option.kind)
        .and_then(|kind| match kind {
            proto::SessionConfigKind::Select(select) => Some(select),
            _ => None,
        }) {
        Some(select) => (
            select_entries(select)
                .into_iter()
                .map(|entry| ModelInfo {
                    id: entry.value.to_string(),
                    name: entry.name.clone(),
                    provider_id: None,
                    reasoning_options: reasoning_options.clone(),
                })
                .collect(),
            Some(select.current_value.to_string()),
        ),
        None => (Vec::new(), None),
    };
    strip_shared_name_prefix(&mut models);

    ModelSelectorConfig {
        providers: Vec::new(),
        models,
        default_model,
        agents: Vec::new(),
        permissions: session_defaults_permissions(defaults),
    }
}

#[async_trait]
impl StandardCodingAgentExecutor for QwenCode {
    fn apply_overrides(&mut self, executor_config: &ExecutorConfig) {
        if let Some(model_id) = executor_config.model_id.as_ref() {
            self.model = Some(model_id.clone());
        }

        if let Some(agent_id) = executor_config.agent_id.as_ref() {
            self.agent = Some(agent_id.clone());
        }
        if let Some(reasoning_id) = executor_config.reasoning_id.as_ref() {
            self.reasoning_effort = Some(reasoning_id.clone());
        }
        if let Some(permission_policy) = executor_config.permission_policy.clone() {
            self.yolo = Some(matches!(permission_policy, PermissionPolicy::Auto));
            self.plan_mode = Some(matches!(permission_policy, PermissionPolicy::Plan));
        }
    }

    fn use_approvals(&mut self, approvals: Arc<dyn ExecutorApprovalService>) {
        self.approvals = Some(approvals);
    }

    async fn spawn(
        &self,
        current_dir: &Path,
        prompt: &str,
        env: &ExecutionEnv,
    ) -> Result<SpawnedChild, ExecutorError> {
        let qwen_command = self.build_command_builder()?.build_initial()?;
        let combined_prompt = self.append_prompt.combine_prompt(prompt);
        let mut harness = AcpAgentHarness::with_session_namespace("qwen_sessions");
        if let Some(model) = &self.model {
            harness = harness.with_model(model);
        }
        if let Some(mode) = self.session_mode() {
            harness = harness.with_mode(mode);
        }
        if let Some(reasoning_effort) = &self.reasoning_effort {
            harness = harness.with_config_option(REASONING_EFFORT_CONFIG_ID, reasoning_effort);
        }
        let approvals = if self.yolo.unwrap_or(false) {
            None
        } else {
            self.approvals.clone()
        };
        harness
            .spawn_with_command(
                current_dir,
                combined_prompt,
                qwen_command,
                env,
                &self.cmd,
                approvals,
            )
            .await
    }

    async fn spawn_follow_up(
        &self,
        current_dir: &Path,
        prompt: &str,
        session_id: &str,
        reset_to_message_id: Option<&str>,
        env: &ExecutionEnv,
    ) -> Result<SpawnedChild, ExecutorError> {
        let qwen_command = self.build_command_builder()?.build_follow_up(&[])?;
        let combined_prompt = self.append_prompt.combine_prompt(prompt);
        let mut harness = AcpAgentHarness::with_session_namespace("qwen_sessions");
        if let Some(model) = &self.model {
            harness = harness.with_model(model);
        }
        if let Some(mode) = self.session_mode() {
            harness = harness.with_mode(mode);
        }
        if let Some(reasoning_effort) = &self.reasoning_effort {
            harness = harness.with_config_option(REASONING_EFFORT_CONFIG_ID, reasoning_effort);
        }
        let approvals = if self.yolo.unwrap_or(false) {
            None
        } else {
            self.approvals.clone()
        };
        harness
            .spawn_follow_up_with_command(
                current_dir,
                combined_prompt,
                session_id,
                reset_to_message_id,
                qwen_command,
                env,
                &self.cmd,
                approvals,
            )
            .await
    }

    fn normalize_logs(
        &self,
        msg_store: Arc<MsgStore>,
        worktree_path: &Path,
    ) -> Vec<tokio::task::JoinHandle<()>> {
        crate::executors::acp::normalize_logs(msg_store, worktree_path)
    }

    // MCP configuration methods
    fn default_mcp_config_path(&self) -> Option<std::path::PathBuf> {
        dirs::home_dir().map(|home| home.join(".qwen").join("settings.json"))
    }

    fn get_availability_info(&self) -> AvailabilityInfo {
        let mcp_config_found = self
            .default_mcp_config_path()
            .map(|p| p.exists())
            .unwrap_or(false);

        let installation_indicator_found = dirs::home_dir()
            .map(|home| home.join(".qwen").join("installation_id").exists())
            .unwrap_or(false);

        if mcp_config_found || installation_indicator_found {
            AvailabilityInfo::InstallationFound
        } else {
            AvailabilityInfo::NotFound
        }
    }

    fn get_preset_options(&self) -> ExecutorConfig {
        ExecutorConfig {
            executor: BaseCodingAgent::QwenCode,
            variant: None,
            model_id: self.model.clone(),
            agent_id: self.agent.clone(),
            reasoning_id: self.reasoning_effort.clone(),
            permission_policy: Some(self.permission_policy()),
        }
    }

    /// Ask the installed CLI which models and session options it can offer.
    /// Both depend on the user's `~/.qwen/settings.json` (providers,
    /// credentials) rather than on anything vibe-kanban knows, so the only
    /// accurate source is an ACP session that is created and immediately
    /// abandoned.
    async fn discover_options(
        &self,
        workdir: Option<&std::path::Path>,
        repo_path: Option<&std::path::Path>,
    ) -> Result<futures::stream::BoxStream<'static, json_patch::Patch>, ExecutorError> {
        use futures::StreamExt as _;

        use crate::{
            executor_discovery::ExecutorConfigCacheKey, executors::utils::executor_options_cache,
        };

        let static_options = || ExecutorDiscoveredOptions {
            model_selector: ModelSelectorConfig {
                permissions: default_permissions(),
                ..Default::default()
            },
            ..Default::default()
        };

        // Probing starts a Node process (and may install the CLI), so only do
        // it where Qwen is actually set up.
        if !matches!(
            self.get_availability_info(),
            AvailabilityInfo::InstallationFound
        ) {
            let options = static_options();
            return Ok(Box::pin(futures::stream::once(async move {
                patch::executor_discovered_options(options)
            })));
        }

        let cache = executor_options_cache();
        let discovery_path = workdir
            .or(repo_path)
            .map(std::path::Path::to_path_buf)
            .or_else(|| std::env::current_dir().ok());
        let cache_key = ExecutorConfigCacheKey::new(
            discovery_path.as_ref(),
            self.discovery_cache_key(),
            BaseCodingAgent::QwenCode,
        );

        if let Some(cached) = cache.get(&cache_key) {
            return Ok(Box::pin(futures::stream::once(async move {
                patch::executor_discovered_options(cached.as_ref().clone().with_loading(false))
            })));
        }

        let initial_options = ExecutorDiscoveredOptions {
            model_selector: ModelSelectorConfig {
                permissions: default_permissions(),
                ..Default::default()
            },
            loading_models: true,
            ..Default::default()
        };

        // A session must be created in an absolute directory.
        let query_cwd = discovery_path
            .clone()
            .unwrap_or_else(|| std::path::PathBuf::from("/"));
        let command_parts = self.build_command_builder()?.build_initial()?;
        let this = self.clone();

        let discovery_stream = async_stream::stream! {
            let env = ExecutionEnv::new(RepoContext::default(), false, String::new());
            let options = match crate::executors::acp::probe_session_defaults(
                &query_cwd,
                command_parts,
                &env,
                &this.cmd,
            )
            .await
            {
                Ok(defaults) => ExecutorDiscoveredOptions {
                    model_selector: model_selector_from_defaults(&defaults),
                    ..Default::default()
                },
                Err(e) => {
                    tracing::warn!("Qwen discovery probe failed: {e}");
                    ExecutorDiscoveredOptions {
                        model_selector: ModelSelectorConfig {
                            permissions: default_permissions(),
                            ..Default::default()
                        },
                        error: Some(format!("{e}")),
                        ..Default::default()
                    }
                }
            };

            let options = options.with_loading(false);
            if options.error.is_none() {
                cache.put(cache_key, options.clone());
            }
            yield patch::executor_discovered_options(options);
        };

        Ok(Box::pin(
            futures::stream::once(
                async move { patch::executor_discovered_options(initial_options) },
            )
            .chain(discovery_stream),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reasoning_option() -> proto::SessionConfigOption {
        proto::SessionConfigOption::select(
            REASONING_EFFORT_CONFIG_ID,
            "Reasoning effort",
            "high",
            vec![
                proto::SessionConfigSelectOption::new("none", "Thinking off"),
                proto::SessionConfigSelectOption::new("low", "Low"),
                proto::SessionConfigSelectOption::new("high", "High"),
                proto::SessionConfigSelectOption::new("max", "Max"),
            ],
        )
        .category(proto::SessionConfigOptionCategory::ThoughtLevel)
    }

    fn model_option() -> proto::SessionConfigOption {
        proto::SessionConfigOption::select(
            MODEL_CONFIG_ID,
            "Model",
            "qwen3.8-max(openai)",
            vec![
                proto::SessionConfigSelectOption::new("qwen3.8-max(openai)", "Qwen 3.8 Max"),
                proto::SessionConfigSelectOption::new(
                    "deepseek-v4.1-flash(openai)",
                    "DeepSeek V4.1 Flash",
                ),
            ],
        )
        .category(proto::SessionConfigOptionCategory::Model)
    }

    fn defaults_with_plan() -> AcpSessionDefaults {
        AcpSessionDefaults {
            modes: Some(proto::SessionModeState::new(
                "auto",
                vec![
                    proto::SessionMode::new("default", "Default"),
                    proto::SessionMode::new("plan", "Plan"),
                ],
            )),
            config_options: vec![model_option(), reasoning_option()],
        }
    }

    #[test]
    fn cli_model_id_strips_the_provider_suffix() {
        assert_eq!(cli_model_id("qwen3.8-max(openai)"), "qwen3.8-max");
        assert_eq!(cli_model_id("qwen3.8-max"), "qwen3.8-max");
        assert_eq!(cli_model_id("weird(id"), "weird(id");
        assert_eq!(cli_model_id("(openai)"), "(openai)");
    }

    #[test]
    fn models_and_effort_come_from_the_probed_session() {
        let config = model_selector_from_defaults(&defaults_with_plan());

        assert_eq!(config.models.len(), 2);
        assert_eq!(config.models[0].id, "qwen3.8-max(openai)");
        assert_eq!(config.models[0].name, "Qwen 3.8 Max");
        assert_eq!(config.default_model.as_deref(), Some("qwen3.8-max(openai)"));

        let efforts = &config.models[0].reasoning_options;
        assert_eq!(
            efforts
                .iter()
                .map(|option| option.id.as_str())
                .collect::<Vec<_>>(),
            vec!["none", "low", "high", "max"]
        );
        assert!(
            efforts
                .iter()
                .find(|option| option.id == "high")
                .unwrap()
                .is_default
        );
        assert_eq!(
            config.models[1]
                .reasoning_options
                .iter()
                .map(|option| option.id.as_str())
                .collect::<Vec<_>>(),
            vec!["none", "low", "high", "max"]
        );
    }

    fn defaults_with_model_names(entries: &[(&str, &str)]) -> AcpSessionDefaults {
        let options: Vec<proto::SessionConfigSelectOption> = entries
            .iter()
            .map(|(id, name)| {
                proto::SessionConfigSelectOption::new(id.to_string(), name.to_string())
            })
            .collect();
        AcpSessionDefaults {
            config_options: vec![
                proto::SessionConfigOption::select(
                    MODEL_CONFIG_ID,
                    "Model",
                    entries[0].0.to_string(),
                    options,
                )
                .category(proto::SessionConfigOptionCategory::Model),
            ],
            ..Default::default()
        }
    }

    #[test]
    fn shared_plan_prefix_is_stripped_from_model_names() {
        let defaults = defaults_with_model_names(&[
            (
                "qwen3.8-max(openai)",
                "[ModelStudio Token Plan for Global/Intl] qwen3.8-max",
            ),
            (
                "deepseek-v4.1-flash(openai)",
                "[ModelStudio Token Plan for Global/Intl] deepseek-v4.1-flash",
            ),
        ]);
        let config = model_selector_from_defaults(&defaults);

        assert_eq!(config.models[0].name, "qwen3.8-max");
        assert_eq!(config.models[1].name, "deepseek-v4.1-flash");
        // Selection still uses the untouched ids.
        assert_eq!(config.models[0].id, "qwen3.8-max(openai)");
        assert_eq!(config.default_model.as_deref(), Some("qwen3.8-max(openai)"));
    }

    #[test]
    fn names_without_a_shared_word_prefix_are_left_alone() {
        // The common prefix ends mid-word, so nothing may be cut.
        let defaults = defaults_with_model_names(&[
            ("qwen3.8-max", "qwen3.8-max"),
            ("qwen3.8-max-preview", "qwen3.8-max-preview"),
        ]);
        let config = model_selector_from_defaults(&defaults);
        assert_eq!(config.models[0].name, "qwen3.8-max");
        assert_eq!(config.models[1].name, "qwen3.8-max-preview");

        // One entry without the plan label keeps every name intact.
        let defaults = defaults_with_model_names(&[("a", "[Plan] a"), ("b", "plain-b")]);
        let config = model_selector_from_defaults(&defaults);
        assert_eq!(config.models[0].name, "[Plan] a");
        assert_eq!(config.models[1].name, "plain-b");
    }

    #[test]
    fn prefix_cutting_stays_at_word_boundaries() {
        let defaults = defaults_with_model_names(&[("a", "Foo Bar-a"), ("b", "Foo Bar-b")]);
        let config = model_selector_from_defaults(&defaults);
        assert_eq!(config.models[0].name, "Bar-a");
        assert_eq!(config.models[1].name, "Bar-b");
    }

    #[test]
    fn single_models_and_empty_remainders_keep_their_names() {
        let defaults = defaults_with_model_names(&[("a", "[Plan] a")]);
        let config = model_selector_from_defaults(&defaults);
        assert_eq!(config.models[0].name, "[Plan] a");

        // Stripping would leave the first name empty.
        let defaults = defaults_with_model_names(&[("a", "Plan "), ("b", "Plan b")]);
        let config = model_selector_from_defaults(&defaults);
        assert_eq!(config.models[0].name, "Plan ");
        assert_eq!(config.models[1].name, "Plan b");
    }

    #[test]
    fn plan_is_offered_only_when_the_agent_has_that_mode() {
        let with_plan = session_defaults_permissions(&defaults_with_plan());
        assert!(with_plan.contains(&PermissionPolicy::Plan));

        let mut defaults = defaults_with_plan();
        defaults.modes = Some(proto::SessionModeState::new(
            "default",
            vec![proto::SessionMode::new("default", "Default")],
        ));
        assert!(!session_defaults_permissions(&defaults).contains(&PermissionPolicy::Plan));
    }

    #[test]
    fn missing_session_state_degrades_gracefully() {
        let config = model_selector_from_defaults(&AcpSessionDefaults::default());
        assert!(config.models.is_empty());
        assert_eq!(config.default_model, None);
        assert_eq!(config.permissions, default_permissions());
    }

    #[test]
    fn supervised_profiles_use_qwens_approval_mode() {
        let mut qwen = QwenCode {
            append_prompt: AppendPrompt::default(),
            model: None,
            agent: None,
            reasoning_effort: None,
            plan_mode: None,
            yolo: None,
            cmd: CmdOverrides::default(),
            approvals: None,
        };

        assert_eq!(qwen.session_mode().as_deref(), Some("default"));

        qwen.apply_overrides(&ExecutorConfig {
            executor: BaseCodingAgent::QwenCode,
            variant: None,
            model_id: None,
            agent_id: None,
            reasoning_id: Some("high".to_string()),
            permission_policy: Some(PermissionPolicy::Plan),
        });

        assert_eq!(qwen.session_mode().as_deref(), Some("plan"));
        assert_eq!(qwen.reasoning_effort.as_deref(), Some("high"));
        assert_eq!(
            qwen.get_preset_options().reasoning_id.as_deref(),
            Some("high")
        );
        assert_eq!(
            qwen.get_preset_options().permission_policy,
            Some(PermissionPolicy::Plan)
        );

        qwen.apply_overrides(&ExecutorConfig {
            executor: BaseCodingAgent::QwenCode,
            variant: None,
            model_id: None,
            agent_id: None,
            reasoning_id: None,
            permission_policy: Some(PermissionPolicy::Auto),
        });

        assert_eq!(qwen.session_mode(), None);
        assert!(qwen.yolo.unwrap_or(false));
    }

    /// Exercises the real ACP probe against the installed CLI. Run manually:
    /// `cargo test -p executors live_probe_smoke -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore = "requires the Qwen CLI and a configured account"]
    async fn live_probe_smoke() {
        let qwen = QwenCode {
            append_prompt: AppendPrompt::default(),
            model: None,
            agent: None,
            reasoning_effort: None,
            plan_mode: None,
            yolo: None,
            cmd: CmdOverrides::default(),
            approvals: None,
        };
        let parts = qwen
            .build_command_builder()
            .unwrap()
            .build_initial()
            .unwrap();
        let env = ExecutionEnv::new(RepoContext::default(), false, String::new());
        let defaults = crate::executors::acp::probe_session_defaults(
            std::path::Path::new("/tmp"),
            parts,
            &env,
            &qwen.cmd,
        )
        .await
        .expect("probe");
        let config = model_selector_from_defaults(&defaults);
        println!("models: {}", config.models.len());
        println!("default: {:?}", config.default_model);
        println!(
            "efforts: {:?}",
            config.models.first().map(|model| model
                .reasoning_options
                .iter()
                .map(|option| option.id.clone())
                .collect::<Vec<_>>())
        );
        println!("permissions: {:?}", config.permissions);
        assert!(!config.models.is_empty());
    }
}
