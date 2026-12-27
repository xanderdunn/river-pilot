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
    pub instructions: String,
    pub read_only: bool,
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
        instructions: start.instructions,
        read_only: start.read_only,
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
