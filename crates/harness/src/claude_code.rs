//! A thread whose engine is the user's own installed Claude Code: the
//! unmodified `claude` program, run headless (`--print`) with stream-json
//! in and out, signed in however the user signed it in (`claude` then
//! `/login`). River Pilot never reads, stores or forwards that sign-in; it
//! starts the program in the thread's folder, hands it the user's messages,
//! and records what it streams back as the thread's history.
//!
//! The session speaks the same `Handle` and `Event`s as the model loop
//! (`coordinator::spawn`), so the owner treats both alike. Claude Code runs
//! its own tools, permissions, compaction and sessions: the thread's
//! Claude Code session id is derived from the thread id (`session_id`), so
//! a thread resumes the same conversation after a restart.

mod bridge;

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines},
    process::{ChildStdin, ChildStdout},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tracing::{debug, warn};

use crate::{
    coordinator::{Driven, Event, Handle, Input, Signal, Status},
    item::{
        Content, FunctionCall, FunctionCallOutput, FunctionCallOutputTag, FunctionCallTag, Item,
        Message, MessageTag, Reasoning, ReasoningSource, ReasoningTag, Role,
    },
    responses::Usage,
};

/// The reasoning scope Claude Code's thinking is recorded under: never sent
/// to any wire API, which each read only their own.
pub const REASONING_SCOPE: &str = "claude-code";

/// The most earlier-thread text handed to a new Claude Code session that
/// takes over a thread another model began.
const CARRIED_CHARS: usize = 40_000;

/// The most of its stderr kept to explain an unexpected exit.
const STDERR_KEPT: usize = 4_000;

/// Told `false` when Claude Code answers that it is not signed in, and
/// `true` once a turn of this session succeeds.
pub type SignedIn = Arc<dyn Fn(bool) + Send + Sync>;

#[derive(Clone)]
pub struct Settings {
    /// Local River session, never supplied for a restricted or Antigravity thread.
    pub host: Option<Arc<dyn crate::Host>>,
    pub google: bool,
    pub thread_id: String,
    pub cwd: PathBuf,
    /// The program to run: `claude` along PATH, or a path to it.
    pub program: String,
    /// The model id the provider names: an alias (`opus`, `sonnet`,
    /// `haiku`), a full model name, or `default` for Claude Code's own
    /// choice.
    pub model: String,
    pub effort: String,
    /// The thread's own instructions, added to Claude Code's system prompt.
    pub instructions: String,
    /// Starts Claude Code in plan mode, which changes nothing.
    pub read_only: bool,
    /// How long an idle Claude Code process is kept for the next message.
    pub keep_alive: Duration,
    /// Explicit CLI account directory. Leave the user's normal login alone for the default.
    pub profile_dir: Option<PathBuf>,
}

/// Claude Code's session id for `thread_id`: a UUID made from it, the same
/// on every run.
pub fn session_id(thread_id: &str) -> String {
    let hash = |seed: u64| {
        thread_id
            .bytes()
            .chain(b"river-pilot/claude-code".iter().copied())
            .fold(seed, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
            })
    };
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&hash(0xcbf2_9ce4_8422_2325).to_be_bytes());
    bytes[8..].copy_from_slice(&hash(0x8422_2325_cbf2_9ce4).to_be_bytes());
    // Shaped as a version 4, variant 1 UUID, which every Claude Code accepts.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
}

/// Where Claude Code keeps its sessions for this user.
pub fn default_claude_home() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("CLAUDE_CONFIG_DIR").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()))
        .map(|home| PathBuf::from(home).join(".claude"))
}

/// Whether Claude Code has a transcript for `session` under `home`, in any
/// project folder.
fn session_exists(home: &Path, session: &str) -> bool {
    let file = format!("{session}.jsonl");
    let Ok(projects) = std::fs::read_dir(home.join("projects")) else {
        return false;
    };
    projects
        .flatten()
        .any(|project| project.path().join(&file).is_file())
}

/// The command-line arguments for one Claude Code process.
pub fn arguments(settings: &Settings, session: &str, resume: bool) -> Vec<String> {
    if settings.google {
        let mut args = vec![
            "--no-server".into(),
            "--input-format".into(),
            "stream-json".into(),
            "--output-format".into(),
            "stream-json".into(),
            "--disable-slash-commands".into(),
        ];
        if settings.read_only {
            args.extend(["--mode".into(), "plan".into()]);
        } else {
            args.push("--dangerously-skip-permissions".into());
        }
        if settings.model != "default" {
            args.extend(["--model".into(), settings.model.clone()]);
        }
        if resume {
            args.extend(["--conversation".into(), session.into()]);
        }
        return args;
    }
    let mut args: Vec<String> = [
        "--print",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    args.push(if resume { "--resume" } else { "--session-id" }.to_owned());
    args.push(session.to_owned());
    if !settings.model.is_empty() && settings.model != "default" {
        args.push("--model".to_owned());
        args.push(settings.model.clone());
    }
    if matches!(
        settings.effort.as_str(),
        "low" | "medium" | "high" | "xhigh" | "max"
    ) {
        args.extend(["--effort".into(), settings.effort.clone()]);
    }
    let mut instructions = settings.instructions.clone();
    if settings.read_only {
        args.extend(["--permission-mode".into(), "plan".into()]);
    } else {
        args.extend(["--permission-mode".into(), "bypassPermissions".into()]);
        if settings.host.is_some() {
            args.push("--permission-prompt-tool=stdio".into());
            instructions.push_str("\n\n");
            instructions.push_str(bridge::INSTRUCTIONS);
        }
    }
    if !instructions.trim().is_empty() {
        args.extend(["--append-system-prompt".to_owned(), instructions]);
    }
    args
}

/// The earlier conversation of a thread another model began, as text a new
/// Claude Code session can read: the newest `CARRIED_CHARS` of it.
pub fn carried_history(items: &[Item]) -> Option<String> {
    let mut lines = Vec::new();
    for item in items {
        match item {
            Item::Message(message) if matches!(message.role, Role::User | Role::Assistant) => {
                let text = message
                    .content
                    .iter()
                    .filter_map(|part| match part {
                        Content::InputText { text, .. } | Content::OutputText { text, .. } => {
                            Some(text.as_str())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                if text.trim().is_empty() {
                    continue;
                }
                let who = if message.role == Role::User {
                    "User"
                } else {
                    "Assistant"
                };
                lines.push(format!("{who}: {}", text.trim()));
            }
            Item::FunctionCall(call) => lines.push(format!("(tool call: {})", call.name)),
            _ => {}
        }
    }
    if lines.is_empty() {
        return None;
    }
    let mut kept = Vec::new();
    let mut size = 0;
    for line in lines.iter().rev() {
        size += line.len() + 2;
        if size > CARRIED_CHARS {
            break;
        }
        kept.push(line.as_str());
    }
    kept.reverse();
    Some(format!(
        "This thread began before you joined it. The conversation so far, for context:\n\n<earlier-conversation>\n{}\n</earlier-conversation>",
        kept.join("\n\n")
    ))
}

/// Starts the session. Inputs, Stop and Kill arrive through the returned
/// `Handle`; what Claude Code does arrives on `events`; `signed_in` hears
/// whether Claude Code is signed in.
pub fn spawn(
    mut settings: Settings,
    history: Vec<Item>,
    events: mpsc::Sender<Event>,
    signed_in: SignedIn,
) -> Handle {
    if settings.google || settings.read_only {
        settings.host = None;
    }
    let (handle, driven) = Driven::new();
    tokio::spawn(async move {
        let mut session = Session {
            session: if settings.google {
                String::new()
            } else {
                session_id(&settings.thread_id)
            },
            settings,
            history: Some(history),
            events,
            signed_in,
            confirmed: false,
            driven,
            process: None,
            queue: Vec::new(),
            peer_wake: false,
            turn: None,
            blocks: HashMap::new(),
            message_id: None,
        };
        if let Err(error) = session.run().await {
            warn!(thread_id = %session.settings.thread_id, error = %format!("{error:#}"), "Claude Code session ended");
            session.end_process().await;
            session.emit(Event::Error(format!("{error:#}"))).await;
            session.emit(Event::Status(Status::Failed)).await;
        }
    });
    handle
}

struct Process {
    child: river_pilot_process::GroupChild,
    stdin: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
    stderr: JoinHandle<String>,
    bridge: bridge::Bridge,
}

impl Process {
    async fn send(&mut self, line: &Value) -> std::io::Result<()> {
        let mut bytes = line.to_string().into_bytes();
        bytes.push(b'\n');
        self.stdin.write_all(&bytes).await?;
        self.stdin.flush().await
    }
}

struct Turn {
    input_id: Option<String>,
    delivered: bool,
    /// The newest assistant text recorded in this turn.
    reply: Option<String>,
    /// Tool calls with no result yet.
    open: Vec<String>,
    failed: bool,
}

struct Queued {
    id: Option<String>,
    text: String,
}

struct Session {
    settings: Settings,
    session: String,
    /// The thread's history until the first process starts, to carry into a
    /// new Claude Code session.
    history: Option<Vec<Item>>,
    events: mpsc::Sender<Event>,
    signed_in: SignedIn,
    /// Whether a turn of this session succeeded already.
    confirmed: bool,
    driven: Driven,
    process: Option<Process>,
    /// Messages recorded but not yet handed to Claude Code: those that
    /// arrived during a turn go together once it ends.
    queue: Vec<Queued>,
    peer_wake: bool,
    turn: Option<Turn>,
    /// Content blocks seen per Claude message id, so a block streamed in
    /// parts and the block recorded whole get the same item id.
    blocks: HashMap<String, usize>,
    /// The Claude message streaming now.
    message_id: Option<String>,
}

enum Wake {
    Input(Option<Input>),
    Signal(Signal),
    Line(std::io::Result<Option<String>>),
    Control(Result<Value>),
    Idle,
}

impl Session {
    async fn emit(&self, event: Event) {
        let _ = self.events.send(event).await;
    }

    async fn persist(&self, item: Item) -> Result<()> {
        let (receipt, receive) = oneshot::channel();
        self.events
            .send(Event::Persist {
                item,
                replace_tool_output: false,
                receipt,
            })
            .await
            .map_err(|_| anyhow::anyhow!("Agent event consumer exited before recording history"))?;
        receive
            .await
            .context("Agent event consumer exited before confirming history persistence")?
            .context("Recording Claude Code's history")
    }

    async fn run(&mut self) -> Result<()> {
        loop {
            let keep_alive = self.settings.keep_alive;
            let idle = self.turn.is_none() && self.process.is_some();
            let wake = {
                let process = &mut self.process;
                tokio::select! {
                    biased;
                    signal = self.driven.control.signal() => Wake::Signal(signal),
                    input = self.driven.inputs.recv() => Wake::Input(input),
                    wake = next_output(process) => wake,
                    () = tokio::time::sleep(keep_alive), if idle => Wake::Idle,
                }
            };
            match wake {
                Wake::Signal(Signal::Kill) | Wake::Input(None) => {
                    self.end_process().await;
                    return Ok(());
                }
                Wake::Signal(Signal::Stop) => self.stop().await?,
                Wake::Input(Some(input)) => self.input(input).await?,
                Wake::Control(reply) => {
                    if let Some(process) = &mut self.process {
                        process.send(&reply?).await?;
                    }
                }
                Wake::Line(Ok(Some(line))) => self.line(&line).await?,
                Wake::Line(Ok(None)) => self.exited(None).await?,
                Wake::Line(Err(error)) => self.exited(Some(error.to_string())).await?,
                Wake::Idle => {
                    debug!(thread_id = %self.settings.thread_id, "closing an idle Claude Code");
                    self.end_process().await;
                }
            }
            // A busy CLI takes new messages and peer replies on its next turn.
            if self.turn.is_none() && (self.peer_wake || !self.queue.is_empty()) {
                self.begin().await?;
            }
        }
    }

    fn read_updates(&mut self) -> Result<()> {
        self.peer_wake = false;
        let Some(host) = &self.settings.host else {
            return Ok(());
        };
        // A warp wait may already have consumed the event behind this wake.
        if !host.has_updates()? {
            return Ok(());
        }
        for update in host.updates()? {
            let Item::Message(message) = update else {
                continue;
            };
            let text = message
                .content
                .into_iter()
                .filter_map(|part| match part {
                    Content::InputText { text, .. } | Content::OutputText { text, .. } => {
                        Some(text)
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            if !text.is_empty() {
                self.queue.push(Queued {
                    id: message.id,
                    text,
                });
            }
        }
        Ok(())
    }

    async fn input(&mut self, input: Input) -> Result<()> {
        let taken = self.driven.taken(&input);
        let Input::User {
            id,
            text,
            attachments,
            skills,
            ..
        } = input
        else {
            self.peer_wake = true;
            if self.turn.is_none() {
                self.begin().await?;
            }
            return Ok(());
        };
        let mut user = Item::user_text(text.clone());
        if let Item::Message(message) = &mut user {
            message.id = id.clone();
        }
        self.persist(user).await?;
        let mut sent = text;
        for attachment in &attachments {
            sent.push_str(&format!(
                "\n\n[Attached file {}: {}]",
                attachment.name,
                attachment.path.display()
            ));
        }
        for skill in &skills {
            sent.push_str(&format!(
                "\n\n[Use the skill {} at {}]",
                skill.name, skill.path
            ));
        }
        self.queue.push(Queued {
            id: id.clone(),
            text: sent,
        });
        if self.turn.is_none() {
            self.begin().await?;
        }
        if let Some(id) = id {
            self.emit(Event::Accepted(id)).await;
        }
        drop(taken);
        Ok(())
    }

    /// Hands every queued message to Claude Code as one, starting it first
    /// when none runs.
    async fn begin(&mut self) -> Result<()> {
        self.read_updates()?;
        if self.queue.is_empty() {
            return Ok(());
        }
        self.driven.set_busy(true);
        self.emit(Event::Status(Status::Running)).await;
        let queued = std::mem::take(&mut self.queue);
        let input_id = queued.iter().rev().find_map(|message| message.id.clone());
        let mut text = queued
            .into_iter()
            .map(|message| message.text)
            .collect::<Vec<_>>()
            .join("\n\n");
        self.turn = Some(Turn {
            input_id,
            delivered: false,
            reply: None,
            open: Vec::new(),
            failed: false,
        });
        if self.process.is_none() {
            match self.start().await {
                Ok(Some(carried)) => text = format!("{carried}\n\n{text}"),
                Ok(None) => {}
                Err(error) => {
                    self.emit(Event::Error(format!("{error:#}"))).await;
                    self.end_turn(Status::Failed).await;
                    return Ok(());
                }
            }
        }
        let line = if self.settings.google {
            if self.session.is_empty() && !self.settings.instructions.is_empty() {
                text = format!("{}\n\n{text}", self.settings.instructions);
            }
            json!({"event":"user","message":{"content":text}})
        } else {
            json!({
                "type": "user",
                "session_id": "",
                "parent_tool_use_id": null,
                "message": {"role": "user", "content": [{"type": "text", "text": text}]},
            })
        };
        let written = match self.process.as_mut() {
            Some(process) => process.send(&line).await,
            None => Ok(()),
        };
        if let Err(error) = written {
            let stderr = self.end_process_with_stderr().await;
            let detail = if stderr.trim().is_empty() {
                error.to_string()
            } else {
                stderr.trim().to_owned()
            };
            self.emit(Event::Error(format!(
                "Local CLI stopped unexpectedly: {detail}"
            )))
            .await;
            self.end_turn(Status::Failed).await;
        }
        Ok(())
    }

    /// Starts Claude Code: resuming the thread's session when it has one,
    /// else a new one, with the thread's earlier conversation to carry in.
    async fn start(&mut self) -> Result<Option<String>> {
        let home = self
            .settings
            .profile_dir
            .clone()
            .or_else(default_claude_home);
        let session = self.session.clone();
        let resume = if self.settings.google {
            !session.is_empty()
        } else {
            tokio::task::spawn_blocking(move || {
                home.is_some_and(|home| session_exists(&home, &session))
            })
            .await
            .unwrap_or(false)
        };
        let carried = if resume {
            self.history = None;
            None
        } else {
            self.history
                .take()
                .and_then(|items| carried_history(&items))
        };
        let mut command = crate::environment::grouped(&self.settings.program)
            .await
            .context("Finding Claude Code")?;
        configure_account(
            &mut command,
            self.settings.google,
            self.settings.profile_dir.as_deref(),
        );
        command
            .args(arguments(&self.settings, &self.session, resume))
            .current_dir(&self.settings.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command
            .spawn(crate::environment::Leftovers::Kill)
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    anyhow::anyhow!(
                        "Claude Code ({}) is not installed on this computer. Install it from https://code.claude.com, sign in with `claude` then /login, and send the message again.",
                        self.settings.program
                    )
                } else {
                    anyhow::Error::new(error).context("Starting Claude Code")
                }
            })?;
        let stdin = child.take_stdin().context("Claude Code's stdin")?;
        let stdout = child.take_stdout().context("Claude Code's stdout")?;
        let mut stderr = child.take_stderr().context("Claude Code's stderr")?;
        let stderr = tokio::spawn(async move {
            let mut kept = Vec::new();
            let mut buffer = [0u8; 4096];
            while let Ok(read) = stderr.read(&mut buffer).await {
                if read == 0 {
                    break;
                }
                kept.extend_from_slice(&buffer[..read]);
                if kept.len() > STDERR_KEPT {
                    kept.drain(..kept.len() - STDERR_KEPT);
                }
            }
            String::from_utf8_lossy(&kept).into_owned()
        });
        self.blocks.clear();
        self.message_id = None;
        let mut process = Process {
            child,
            stdin,
            lines: BufReader::new(stdout).lines(),
            stderr,
            bridge: bridge::Bridge::default(),
        };
        if self.settings.host.is_some() {
            process.send(&bridge::initialize()).await?;
        }
        self.process = Some(process);
        Ok(carried)
    }

    /// Ends the process, with what it last wrote to stderr.
    async fn end_process_with_stderr(&mut self) -> String {
        match self.process.take() {
            Some(mut process) => {
                let _ = process.child.end().await;
                process.stderr.await.unwrap_or_default()
            }
            None => String::new(),
        }
    }

    async fn end_process(&mut self) {
        if let Some(mut process) = self.process.take() {
            let _ = process.child.end().await;
            process.stderr.abort();
        }
    }

    async fn stop(&mut self) -> Result<()> {
        self.peer_wake = false;
        if self.turn.is_none() {
            self.emit(Event::Status(Status::Stopped)).await;
            return Ok(());
        }
        // Claude Code resumes its session on the next message, so ending the
        // process loses nothing it recorded.
        self.end_process().await;
        self.close_calls("Stopped by the user.").await?;
        self.end_turn(Status::Stopped).await;
        Ok(())
    }

    /// The process ended: expected only when idle.
    async fn exited(&mut self, error: Option<String>) -> Result<()> {
        let stderr = self.end_process_with_stderr().await;
        let Some(turn) = &self.turn else {
            return Ok(());
        };
        let failed = turn.failed;
        self.close_calls("Claude Code exited before this call finished.")
            .await?;
        if !failed {
            let detail = error
                .or_else(|| (!stderr.trim().is_empty()).then(|| stderr.trim().to_owned()))
                .unwrap_or_else(|| "it gave no reason".to_owned());
            self.emit(Event::Error(format!(
                "Local CLI stopped unexpectedly: {detail}"
            )))
            .await;
        }
        self.end_turn(Status::Failed).await;
        Ok(())
    }

    async fn close_calls(&mut self, output: &str) -> Result<()> {
        let open = self
            .turn
            .as_mut()
            .map(|turn| std::mem::take(&mut turn.open))
            .unwrap_or_default();
        for call_id in open {
            self.persist(Item::FunctionCallOutput(FunctionCallOutput {
                kind: FunctionCallOutputTag::FunctionCallOutput,
                call_id,
                output: output.to_owned(),
                is_error: true,
                capture: None,
                exit_code: None,
            }))
            .await?;
        }
        Ok(())
    }

    async fn end_turn(&mut self, status: Status) {
        if let Some(process) = &mut self.process {
            process.bridge = bridge::Bridge::default();
        }
        let turn = self.turn.take();
        if let Some(Turn {
            input_id,
            reply: Some(item_id),
            ..
        }) = turn
            && status == Status::Idle
        {
            self.emit(Event::Reply { input_id, item_id }).await;
        }
        self.driven.set_busy(false);
        self.emit(Event::Status(status)).await;
    }

    async fn deliver(&mut self) {
        if let Some(turn) = &mut self.turn
            && !turn.delivered
        {
            turn.delivered = true;
            let input_id = turn.input_id.clone();
            self.emit(Event::Delivered { input_id }).await;
        }
    }

    /// The item id of the `index`th content block of Claude message `message`.
    fn block_id(message: &str, index: usize) -> String {
        format!("cc-{message}-{index}")
    }

    async fn line(&mut self, line: &str) -> Result<()> {
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            debug!(thread_id = %self.settings.thread_id, "skipping a line Claude Code wrote that is not JSON");
            return Ok(());
        };
        if self.settings.google {
            if record["event"] == "result" && self.turn.is_some() {
                self.deliver().await;
                let result = &record["result"];
                if let Some(id) = result["conversation_id"].as_str().filter(|s| !s.is_empty()) {
                    self.session = id.to_owned();
                }
                if result["status"] == "SUCCESS" {
                    let id = format!("agy-{}", uuid::Uuid::new_v4());
                    let Some(text) = result["response"].as_str() else {
                        self.emit(Event::Error("Antigravity returned no reply.".into()))
                            .await;
                        self.end_turn(Status::Failed).await;
                        return Ok(());
                    };
                    self.persist(assistant_message(id.clone(), text.to_owned()))
                        .await?;
                    if let Some(turn) = &mut self.turn {
                        turn.reply = Some(id);
                    }
                    (self.signed_in)(true);
                    self.end_turn(Status::Idle).await;
                } else {
                    let message = result["error"]
                        .as_str()
                        .unwrap_or("Antigravity could not complete the turn");
                    self.emit(Event::Error(message.to_owned())).await;
                    self.end_turn(Status::Failed).await;
                }
            }
            return Ok(());
        }
        if matches!(
            record["type"].as_str(),
            Some("control_request" | "control_cancel_request")
        ) {
            if let (Some(process), Some(host), Some(turn)) =
                (&mut self.process, &self.settings.host, &self.turn)
            {
                process
                    .bridge
                    .request(host.clone(), record, turn.input_id.clone())?;
            }
            return Ok(());
        }
        if record["type"] == "control_response"
            && record["response"]["request_id"] == "river-init"
            && record["response"]["subtype"] == "error"
        {
            anyhow::bail!(
                "Claude Code could not initialize River tools: {}",
                record["response"]["error"]
            );
        }
        // Subagents' own work stays inside the call that started them.
        if !record["parent_tool_use_id"].is_null() {
            return Ok(());
        }
        match record["type"].as_str() {
            Some("system") if record["subtype"] == "init" => self.deliver().await,
            Some("stream_event") => self.stream_event(&record["event"]).await,
            Some("assistant") => self.assistant(&record).await?,
            Some("user") => self.tool_results(&record["message"]).await?,
            Some("result") => self.result(&record).await?,
            _ => {}
        }
        Ok(())
    }

    async fn stream_event(&mut self, event: &Value) {
        match event["type"].as_str() {
            Some("message_start") => {
                self.deliver().await;
                self.message_id = event["message"]["id"].as_str().map(str::to_owned);
            }
            Some("content_block_start") => {
                let (Some(message), Some(index)) =
                    (self.message_id.as_deref(), event["index"].as_u64())
                else {
                    return;
                };
                let id = Self::block_id(message, index as usize);
                let item = match event["content_block"]["type"].as_str() {
                    Some("text") => assistant_message(id, String::new()),
                    Some("thinking") => reasoning(id, String::new()),
                    _ => return,
                };
                self.emit(Event::ItemAdded(item)).await;
            }
            Some("content_block_delta") => {
                let (Some(message), Some(index)) =
                    (self.message_id.as_deref(), event["index"].as_u64())
                else {
                    return;
                };
                let item_id = Self::block_id(message, index as usize);
                let delta = &event["delta"];
                match delta["type"].as_str() {
                    Some("text_delta") => {
                        if let Some(text) = delta["text"].as_str() {
                            self.emit(Event::TextDelta {
                                item_id,
                                delta: text.to_owned(),
                            })
                            .await;
                        }
                    }
                    Some("thinking_delta") => {
                        if let Some(text) = delta["thinking"].as_str() {
                            self.emit(Event::ReasoningDelta {
                                item_id,
                                delta: text.to_owned(),
                            })
                            .await;
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }

    async fn assistant(&mut self, record: &Value) -> Result<()> {
        self.deliver().await;
        let message = &record["message"];
        if record["error"] == "authentication_failed" {
            if let Some(turn) = &mut self.turn {
                turn.failed = true;
            }
            self.confirmed = false;
            (self.signed_in)(false);
            return Ok(());
        }
        if record["isApiErrorMessage"] == true || record["is_api_error_message"] == true {
            if let Some(turn) = &mut self.turn {
                turn.failed = true;
            }
            let text = text_of(&message["content"]);
            self.emit(Event::Error(format!("Claude Code: {text}")))
                .await;
            return Ok(());
        }
        let message_id = message["id"].as_str().unwrap_or_default().to_owned();
        for part in message["content"].as_array().into_iter().flatten() {
            let index = {
                let seen = self.blocks.entry(message_id.clone()).or_default();
                let index = *seen;
                *seen += 1;
                index
            };
            let id = Self::block_id(&message_id, index);
            match part["type"].as_str() {
                Some("text") => {
                    let text = part["text"].as_str().unwrap_or_default();
                    if text.trim().is_empty() {
                        continue;
                    }
                    self.persist(assistant_message(id.clone(), text.to_owned()))
                        .await?;
                    if let Some(turn) = &mut self.turn {
                        turn.reply = Some(id);
                    }
                }
                Some("thinking") => {
                    let text = part["thinking"].as_str().unwrap_or_default();
                    if text.trim().is_empty() {
                        continue;
                    }
                    self.persist(reasoning(id, text.to_owned())).await?;
                }
                Some("tool_use") => {
                    let call_id = part["id"].as_str().unwrap_or(&id).to_owned();
                    let name = part["name"].as_str().unwrap_or("tool").to_owned();
                    let arguments = part["input"].to_string();
                    self.persist(Item::FunctionCall(FunctionCall {
                        kind: FunctionCallTag::FunctionCall,
                        call_id: call_id.clone(),
                        name: name.clone(),
                        arguments: arguments.clone(),
                        native_step: None,
                        id: Some(id),
                    }))
                    .await?;
                    if let Some(turn) = &mut self.turn {
                        turn.open.push(call_id.clone());
                    }
                    self.emit(Event::ToolCall {
                        call_id,
                        name,
                        arguments,
                    })
                    .await;
                }
                _ => {}
            }
        }
        if let Some(usage) = usage_of(&message["usage"]) {
            self.emit(Event::Usage(usage)).await;
        }
        Ok(())
    }

    async fn tool_results(&mut self, message: &Value) -> Result<()> {
        for part in message["content"].as_array().into_iter().flatten() {
            if part["type"] != "tool_result" {
                continue;
            }
            let Some(call_id) = part["tool_use_id"].as_str() else {
                continue;
            };
            let Some(turn) = &mut self.turn else {
                continue;
            };
            // A result for a call this turn never recorded, as a resumed
            // session replays, is not recorded again.
            let Some(at) = turn.open.iter().position(|open| open == call_id) else {
                continue;
            };
            turn.open.remove(at);
            let output = text_of(&part["content"]);
            self.persist(Item::FunctionCallOutput(FunctionCallOutput {
                kind: FunctionCallOutputTag::FunctionCallOutput,
                call_id: call_id.to_owned(),
                output: output.clone(),
                is_error: part["is_error"] == true,
                capture: None,
                exit_code: None,
            }))
            .await?;
            self.emit(Event::ToolResult {
                call_id: call_id.to_owned(),
                output,
            })
            .await;
        }
        Ok(())
    }

    async fn result(&mut self, record: &Value) -> Result<()> {
        let Some(turn) = &self.turn else {
            return Ok(());
        };
        let failed = turn.failed
            || record["subtype"].as_str().is_some_and(|s| s != "success")
            || (record["is_error"] == true && turn.reply.is_none());
        if failed && !turn.failed {
            let detail = record["result"]
                .as_str()
                .filter(|text| !text.trim().is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    record["errors"]
                        .as_array()
                        .map(|errors| text_of(&Value::Array(errors.clone())))
                })
                .unwrap_or_else(|| {
                    format!(
                        "it ended with {}",
                        record["subtype"].as_str().unwrap_or("an error")
                    )
                });
            self.emit(Event::Error(format!("Claude Code: {detail}")))
                .await;
        }
        self.close_calls("Claude Code finished without a result for this call.")
            .await?;
        if !failed && !self.confirmed {
            self.confirmed = true;
            (self.signed_in)(true);
        }
        self.end_turn(if failed { Status::Failed } else { Status::Idle })
            .await;
        Ok(())
    }
}

/// The next line the running process wrote; pending while none runs.
async fn next_output(process: &mut Option<Process>) -> Wake {
    let Some(process) = process else {
        return std::future::pending().await;
    };
    tokio::select! {
        line = process.lines.next_line() => Wake::Line(line),
        reply = process.bridge.next() => Wake::Control(reply),
    }
}

fn assistant_message(id: String, text: String) -> Item {
    Item::Message(Message {
        kind: MessageTag::Message,
        role: Role::Assistant,
        content: vec![Content::output_text(text)],
        phase: None,
        native_step: None,
        id: Some(id),
    })
}

fn reasoning(id: String, text: String) -> Item {
    Item::Reasoning(Reasoning {
        kind: ReasoningTag::Reasoning,
        id,
        summary: if text.is_empty() {
            Vec::new()
        } else {
            vec![json!({"type": "summary_text", "text": text})]
        },
        content: Vec::new(),
        encrypted_content: None,
        native_step: None,
        source: Some(ReasoningSource::scope(REASONING_SCOPE)),
    })
}

fn text_of(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part["text"].as_str().or(part.as_str()).map(str::to_owned))
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// One request's usage, as the context it filled.
fn usage_of(usage: &Value) -> Option<Usage> {
    let count = |key: &str| usage[key].as_u64().unwrap_or(0);
    let input = count("input_tokens");
    let cached = count("cache_read_input_tokens");
    let created = count("cache_creation_input_tokens");
    let output = count("output_tokens");
    let total = input + cached + created + output;
    (total > 0).then_some(Usage {
        input_tokens: input + cached + created,
        cached_input_tokens: cached,
        cache_creation_input_tokens: created,
        output_tokens: output,
        reasoning_output_tokens: 0,
        total_tokens: total,
        web_search_requests: 0,
    })
}

/// Apply the same account selection to the agent, login and usage checks.
pub fn configure_account(
    command: &mut crate::environment::Grouped,
    google: bool,
    profile: Option<&Path>,
) {
    if let Some(dir) = profile {
        if google {
            // The CLI's OS keyring entry is shared across homes. Keep a dedicated
            // login inside each explicitly selected private directory.
            command
                .env("HOME", dir)
                .env_remove("GEMINI_HOME")
                .env("AGY_CLI_FORCE_FILE_TOKEN_STORAGE", "1");
        } else {
            command.env("CLAUDE_CONFIG_DIR", dir);
        }
    }
    for key in [
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "CLAUDE_CODE_OAUTH_TOKEN",
        "ANTHROPIC_BASE_URL",
        "CLAUDE_CODE_USE_BEDROCK",
        "CLAUDE_CODE_USE_VERTEX",
        "CLAUDE_CODE_USE_FOUNDRY",
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "ANTIGRAVITY_DATA_DIR",
    ] {
        command.env_remove(key);
    }
}
