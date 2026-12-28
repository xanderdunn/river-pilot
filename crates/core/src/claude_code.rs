//! Threads that run on the user's own installed Claude Code
//! (`Api::ClaudeCode`, `presets/claude-code.toml`): the glue between a
//! thread and `river_pilot_harness::claude_code`. Claude Code signs in on
//! its own (`claude`, then `/login`); River Pilot never sees that sign-in.

use std::{
    collections::HashMap,
    path::PathBuf,
    process::Stdio,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

use anyhow::{Result, bail};
use parking_lot::Mutex;
use river_pilot_harness::claude_code;

use crate::app::Core;

/// The Needs-you card shown while Claude Code is not signed in.
pub const SIGN_IN_TITLE: &str = "Sign in to Claude Code";

/// How long a found Claude Code is taken as still installed.
const FOUND_FOR: Duration = Duration::from_secs(300);

/// How long `claude --version` may take.
const VERSION_DEADLINE: Duration = Duration::from_secs(20);

/// How long an idle Claude Code process waits for a thread's next message.
const KEEP_ALIVE: Duration = Duration::from_secs(600);

static FOUND: LazyLock<Mutex<HashMap<String, Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Fails unless `provider`'s Claude Code program runs here: what the
/// provider check in Settings and the model picker report.
pub async fn require_installed(google: bool) -> Result<()> {
    let program = if google { "agy" } else { "claude" }.to_owned();
    if FOUND
        .lock()
        .get(&program)
        .is_some_and(|at| at.elapsed() < FOUND_FOR)
    {
        return Ok(());
    }
    let label = if google { "Antigravity" } else { "Claude Code" };
    let missing = || {
        if google {
            return anyhow::anyhow!(
                "Antigravity (agy) is not installed on this computer. Install the Antigravity CLI and run agy login."
            );
        }
        anyhow::anyhow!(
            "Claude Code ({program}) is not installed on this computer. Install it from https://code.claude.com, then run `claude` and type /login to sign in."
        )
    };
    let mut command = river_pilot_harness::environment::grouped(&program)
        .await
        .map_err(|_| missing())?;
    command
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let output = command
        .output(
            Some(VERSION_DEADLINE),
            river_pilot_harness::environment::Leftovers::Kill,
        )
        .await;
    match output {
        Ok(output) if output.status.success() => {
            FOUND.lock().insert(program, Instant::now());
            Ok(())
        }
        Ok(output) => bail!(
            "{label} ({program}) did not start: `{program} --version` exited with {}",
            output.status
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Err(missing()),
        Err(error) => bail!("{label} ({program}) did not start: {error}"),
    }
}

/// What a thread's Claude Code session runs with.
pub(crate) struct Start {
    pub thread_id: String,
    pub cwd: PathBuf,
    pub profile: String,
    pub google: bool,
    pub model: String,
    pub effort: String,
    pub instructions: String,
    pub read_only: bool,
    pub host: Option<Arc<dyn river_pilot_harness::Host>>,
    pub history: Vec<river_pilot_harness::Item>,
}

/// Starts the session for a thread, its events on `events`.
pub(crate) fn spawn(
    core: &Core,
    start: Start,
    events: tokio::sync::mpsc::Sender<river_pilot_harness::Event>,
) -> river_pilot_harness::Handle {
    let settings = claude_code::Settings {
        thread_id: start.thread_id,
        cwd: start.cwd,
        program: if start.google { "agy" } else { "claude" }.to_owned(),
        google: start.google,
        model: start.model,
        effort: start.effort,
        instructions: start.instructions,
        read_only: start.read_only,
        host: start.host,
        keep_alive: KEEP_ALIVE,
        profile_dir: (start.profile != "default").then(|| PathBuf::from(start.profile)),
    };
    let notified = core.clone();
    let title = if start.google {
        "Sign in to Antigravity"
    } else {
        SIGN_IN_TITLE
    };
    let text =
        "Open Settings → Providers, sign in to the selected account, then resend your message.";
    let signed_in: claude_code::SignedIn = Arc::new(move |signed_in| {
        if signed_in {
            crate::errors::withdraw(&notified, title);
        } else {
            crate::errors::needs_you(&notified, title, text);
        }
    });
    claude_code::spawn(settings, start.history, events, signed_in)
}

/// The small part of the local CLI's control responses that Pilot needs.
/// Never return the CLI's full initialization or account record to the webview.
pub struct ProfileInfo {
    pub models: Vec<river_pilot_harness::responses::ModelEntry>,
    pub model_names: std::collections::BTreeMap<String, String>,
    pub signed_out: bool,
    pub plan: Option<String>,
    pub usage: serde_json::Value,
}

// The CLI usually lists only the rolling alias for the current Opus.
// Keep the explicit selection usable when the CLI moves it to a standalone row.
const OPUS_ID: &str = "opus-5.6";
const OPUS_CLI_ID: &str = "claude-opus-5-6";

pub(crate) fn cli_model(id: &str) -> &str {
    if id == OPUS_ID { OPUS_CLI_ID } else { id }
}

fn profile_info(output: &[u8]) -> Result<ProfileInfo> {
    use serde_json::Value;
    let mut init = Value::Null;
    let mut usage = Value::Null;
    for line in output.split(|b| *b == b'\n') {
        let Ok(record) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        let response = &record["response"];
        if record["type"] != "control_response" || response["subtype"] != "success" {
            continue;
        }
        match response["request_id"].as_str() {
            Some("initialize") => init = response["response"].clone(),
            Some("get_usage") => usage = response["response"].clone(),
            _ => {}
        }
    }
    if init.is_null() {
        bail!("Claude Code did not return its profile.");
    }
    use river_pilot_harness::responses::ModelEntry;
    let mut models = Vec::<ModelEntry>::new();
    let mut add = |model: ModelEntry| {
        if !models.iter().any(|known| known.id == model.id) {
            models.push(model);
        }
    };

    for entry in init["models"].as_array().into_iter().flatten() {
        if let Some(id) = entry["value"]
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            let mut model = ModelEntry {
                id: id.to_owned(),
                display_name: entry["displayName"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_owned),
                ..ModelEntry::default()
            };

            model.chat.efforts = entry["supportedEffortLevels"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|value| value.as_str().map(str::to_owned))
                .collect();
            if id == OPUS_CLI_ID {
                model.id = OPUS_ID.to_owned();
            }
            if id == "opus" && entry["resolvedModel"] == OPUS_CLI_ID {
                let mut pinned = model.clone();
                pinned.id = OPUS_ID.to_owned();
                pinned.display_name = Some("Opus 5.6".to_owned());
                model.display_name = Some("Opus 5.6 (alias)".to_owned());
                add(pinned);
            }
            add(model);
        }
    }
    let model_names = models
        .iter()
        .filter_map(|m| Some((m.id.clone(), m.display_name.clone()?)))
        .collect();
    // The usage tier can be shared by multiple marketed plans.
    let plan = init["account"]["subscriptionType"]
        .as_str()
        .or_else(|| usage["subscription_type"].as_str())
        .map(str::to_owned);
    let signed_out = init["account"]["tokenSource"] == "none"
        && plan.is_none()
        && !usage["rate_limits"].is_object();
    Ok(ProfileInfo {
        models,
        model_names,
        signed_out,
        plan,
        usage: usage["rate_limits"].take(),
    })
}

/// SDK control messages only. Never start a user turn or load a project's tools.
pub async fn query(profile: &str, include_usage: bool) -> Result<ProfileInfo> {
    use river_pilot_harness::environment::{self, Leftovers};
    use std::io::{Seek, Write};
    let dir = (profile != "default").then(|| std::path::Path::new(profile));
    if dir.is_some_and(|path| !path.is_absolute() || !path.is_dir()) {
        bail!("Choose an existing absolute Claude config folder.");
    }
    let mut command = environment::grouped("claude").await?;
    claude_code::configure_account(&mut command, false, dir);
    let cwd = tempfile::tempdir()?;
    let mut input = tempfile::tempfile()?;
    for kind in std::iter::once("initialize").chain(include_usage.then_some("get_usage")) {
        let request = serde_json::json!({"type":"control_request","request_id":kind,"request":{"subtype":kind}});
        writeln!(input, "{request}")?;
    }
    input.rewind()?;
    command
        .current_dir(cwd.path())
        .args([
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
            "--no-session-persistence",
            "--tools",
            "",
            "--strict-mcp-config",
        ])
        .stdin(input);
    let out = command
        .output(Some(Duration::from_secs(25)), Leftovers::Kill)
        .await?;
    if !out.status.success() {
        bail!("Claude Code could not read its profile.");
    }
    profile_info(&out.stdout)
}

#[cfg(test)]
mod profile_tests {
    use super::*;

    #[test]
    fn reports_models_without_implying_login_and_preserves_context_suffixes() {
        let profile = profile_info(br#"{"type":"control_response","response":{"request_id":"initialize","subtype":"success","response":{"account":{"tokenSource":"none"},"models":[{"value":"default","displayName":"Opus Preview","supportedEffortLevels":["medium","high"]},{"value":"claude-fable-example[1m]","displayName":"Fable"},{"value":"default"},{}]}}}
{"type":"control_response","response":{"request_id":"get_usage","subtype":"success","response":{"rate_limits":null}}}"#).unwrap();
        assert!(profile.signed_out);
        assert_eq!(
            profile.models[0].display_name.as_deref(),
            Some("Opus Preview")
        );
        assert_eq!(profile.models[0].chat.efforts, ["medium", "high"]);
        assert_eq!(
            profile
                .models
                .iter()
                .map(|m| m.id.as_str())
                .collect::<Vec<_>>(),
            ["default", "claude-fable-example[1m]"]
        );
        assert_eq!(profile.model_names["claude-fable-example[1m]"], "Fable");
        assert!(profile.usage.is_null());
    }

    fn profile_with_models(models: serde_json::Value) -> ProfileInfo {
        let record = serde_json::json!({
            "type": "control_response",
            "response": {"request_id":"initialize", "subtype":"success","response":{"models":models}}
        });
        profile_info(record.to_string().as_bytes()).unwrap()
    }

    #[test]
    fn explicit_opus_runs_the_resolved_cli_model_and_keeps_its_efforts() {
        let profile = profile_with_models(serde_json::json!([
            {"value":"default","resolvedModel":"claude-opus-5-6"},
            {"value":"opus","displayName":"Opus 5.6","resolvedModel":"claude-opus-5-6","supportedEffortLevels":["medium","max"]},
            {"value":"claude-opus-5-6","displayName":"Opus 5.6"}
        ]));
        let routes: Vec<_> = profile.models.iter().map(|m| cli_model(&m.id)).collect();
        assert_eq!(
            routes.iter().filter(|s| **s == "claude-opus-5-6").count(),
            1
        );
        assert!(routes.contains(&"opus"));
        let pinned = profile.models.iter().find(|m| m.id == "opus-5.6").unwrap();
        assert_eq!(cli_model(&pinned.id), "claude-opus-5-6");
        assert_eq!(pinned.chat.efforts, ["medium", "max"]);
        assert_ne!(profile.model_names["opus"], profile.model_names["opus-5.6"]);
    }

    #[test]
    fn opus_label_alone_does_not_advertise_an_unavailable_version() {
        let profile = profile_with_models(serde_json::json!([
            {"value":"opus","displayName":"Opus 5.6","resolvedModel":"claude-opus-5-5"}
        ]));
        assert_eq!(profile.models.len(), 1);
        assert_eq!(cli_model(&profile.models[0].id), "opus");
    }

    #[test]
    fn reads_plan_and_usage_even_when_replies_arrive_out_of_order() {
        let profile = profile_info(br#"{"type":"control_response","response":{"request_id":"get_usage","subtype":"success","response":{"subscription_type":"max","rate_limits":{"five_hour":{"utilization":72}}}}}
{"type":"control_response","response":{"request_id":"initialize","subtype":"success","response":{"account":{"subscriptionType":"Claude Ultra"}}}}"#).unwrap();
        assert!(!profile.signed_out);
        assert_eq!(profile.plan.as_deref(), Some("Claude Ultra"));
        assert_eq!(profile.usage["five_hour"]["utilization"], 72);
    }
}
