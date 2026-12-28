//! `claude_code` against a stand-in `claude`: a shell script that answers
//! each stream-json message it reads with a recorded stream.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::sync::mpsc;

use crate::{
    claude_code::{self, Settings, SignedIn},
    coordinator::{Event, Input, Status},
    item::{Content, Item, Role},
};

/// A turn that reads a file with a tool, then answers: what Claude Code
/// streams with `--include-partial-messages`, one record per content block.
const TURN: &str = r#"{"type":"system","subtype":"init","cwd":"/w","session_id":"s","tools":["Bash","Read"],"model":"claude-opus","parent_tool_use_id":null}
{"type":"stream_event","event":{"type":"message_start","message":{"id":"msg_1","role":"assistant","content":[]}},"parent_tool_use_id":null,"session_id":"s"}
{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}},"parent_tool_use_id":null,"session_id":"s"}
{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Reading "}},"parent_tool_use_id":null,"session_id":"s"}
{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"it."}},"parent_tool_use_id":null,"session_id":"s"}
{"type":"assistant","message":{"id":"msg_1","role":"assistant","content":[{"type":"text","text":"Reading it."}],"usage":{"input_tokens":10,"cache_read_input_tokens":100,"output_tokens":5}},"parent_tool_use_id":null,"session_id":"s"}
{"type":"assistant","message":{"id":"msg_1","role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"Read","input":{"file_path":"/w/a.txt"}}],"usage":{"input_tokens":10,"cache_read_input_tokens":100,"output_tokens":20}},"parent_tool_use_id":null,"session_id":"s"}
{"type":"assistant","message":{"id":"msg_sub","role":"assistant","content":[{"type":"text","text":"a subagent's own words"}]},"parent_tool_use_id":"toolu_1","session_id":"s"}
{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","content":[{"type":"text","text":"hello"}]}]},"parent_tool_use_id":null,"session_id":"s"}
{"type":"stream_event","event":{"type":"message_start","message":{"id":"msg_2","role":"assistant","content":[]}},"parent_tool_use_id":null,"session_id":"s"}
{"type":"assistant","message":{"id":"msg_2","role":"assistant","content":[{"type":"text","text":"It says hello."}],"usage":{"input_tokens":12,"cache_read_input_tokens":130,"output_tokens":6}},"parent_tool_use_id":null,"session_id":"s"}
{"type":"result","subtype":"success","is_error":false,"result":"It says hello.","session_id":"s","num_turns":2}
"#;

/// What Claude Code 2.1 streams when it is not signed in, as recorded,
/// trimmed to the fields read.
const SIGNED_OUT: &str = r#"{"type":"system","subtype":"init","cwd":"/w","session_id":"s","tools":["Bash"]}
{"type":"assistant","message":{"id":"61959ae5-437f-4a8b-b38c-9d24c693c9fc","model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"Not logged in · Please run /login"}]},"parent_tool_use_id":null,"session_id":"s","error":"authentication_failed","is_api_error_message":true}
{"type":"result","subtype":"success","is_error":true,"result":"Not logged in · Please run /login","session_id":"s","num_turns":1}
"#;

struct Fake {
    _dir: tempfile::TempDir,
    program: PathBuf,
    args: PathBuf,
    stdin: PathBuf,
}

/// A `claude` that records its arguments and every line it reads, and
/// answers each line with `stream`, after `pause` when given.
fn fake(stream: &str, pause: Option<u32>) -> Fake {
    let dir = tempfile::TempDir::new().unwrap();
    let stream_file = dir.path().join("stream.jsonl");
    std::fs::write(&stream_file, stream).unwrap();
    let args = dir.path().join("args");
    let stdin = dir.path().join("stdin");
    let program = dir.path().join("claude");
    let sleep = pause.map(|s| format!("sleep {s}\n")).unwrap_or_default();
    std::fs::write(
        &program,
        format!(
            "#!/bin/sh\nprintf '%s' \"$CLAUDE_CONFIG_DIR\" > '{}'/profile\nprintf '%s\\n' \"$@\" > '{}'\nwhile IFS= read -r line; do\n  printf '%s\\n' \"$line\" >> '{}'\n  {sleep}cat '{}'\ndone\n",
            dir.path().display(),
            args.display(),
            stdin.display(),
            stream_file.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    Fake {
        _dir: dir,
        program,
        args,
        stdin,
    }
}

fn settings(program: &Path, cwd: &Path, home: Option<PathBuf>) -> Settings {
    Settings {
        host: None,
        thread_id: "thread-1".to_owned(),
        cwd: cwd.to_owned(),
        google: false,
        program: program.display().to_string(),
        model: "opus".to_owned(),
        effort: "high".to_owned(),
        instructions: "Answer briefly.".to_owned(),
        read_only: false,
        keep_alive: Duration::from_secs(60),
        profile_dir: home,
    }
}

fn user(id: &str, text: &str) -> Input {
    Input::User {
        id: Some(id.to_owned()),
        text: text.to_owned(),
        attachments: Vec::new(),
        skills: Vec::new(),
        fold_if_silent: false,
    }
}

/// The session's events, each persist acknowledged as it comes, as the
/// owner does.
fn acked(mut events: mpsc::Receiver<Event>) -> mpsc::Receiver<Event> {
    let (tx, rx) = mpsc::channel(256);
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            let event = match event {
                Event::Persist {
                    item,
                    replace_tool_output,
                    receipt,
                } => {
                    let _ = receipt.send(Ok(()));
                    let (dropped, _) = tokio::sync::oneshot::channel();
                    Event::Persist {
                        item,
                        replace_tool_output,
                        receipt: dropped,
                    }
                }
                event => event,
            };
            if tx.send(event).await.is_err() {
                break;
            }
        }
    });
    rx
}

/// Every event up to and including the turn's end status.
async fn turn(events: &mut mpsc::Receiver<Event>) -> Vec<Event> {
    let mut seen = Vec::new();
    loop {
        let event = tokio::time::timeout(Duration::from_secs(20), events.recv())
            .await
            .expect("an event")
            .expect("the session runs");
        let done = matches!(
            event,
            Event::Status(Status::Idle | Status::Failed | Status::Stopped)
        );
        seen.push(event);
        if done {
            return seen;
        }
    }
}

fn persisted(events: &[Event]) -> Vec<&Item> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Persist { item, .. } => Some(item),
            _ => None,
        })
        .collect()
}

fn quiet() -> (SignedIn, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let (ins, outs) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (i, o) = (ins.clone(), outs.clone());
    let signed_in: SignedIn = Arc::new(move |signed| {
        if signed {
            i.fetch_add(1, Ordering::SeqCst);
        } else {
            o.fetch_add(1, Ordering::SeqCst);
        }
    });
    (signed_in, ins, outs)
}

#[tokio::test]
async fn turns_use_their_own_claude_config_folder() {
    let cwd = tempfile::TempDir::new().unwrap();
    for name in ["first account", "second account"] {
        let fake = fake(TURN, None);
        let home = cwd.path().join(name);
        std::fs::create_dir(&home).unwrap();
        let (tx, rx) = mpsc::channel(256);
        let mut events = acked(rx);
        let handle = claude_code::spawn(
            settings(&fake.program, cwd.path(), Some(home.clone())),
            Vec::new(),
            tx,
            quiet().0,
        );
        handle.send(user("m1", "Read a.txt")).await.unwrap();
        let _ = turn(&mut events).await;
        let profile = std::fs::read_to_string(fake._dir.path().join("profile")).unwrap();
        assert_eq!(Path::new(&profile), home);
    }
}

#[tokio::test]
async fn a_turn_records_claude_code_s_messages_tools_and_reply() {
    let fake = fake(TURN, None);
    let cwd = tempfile::TempDir::new().unwrap();
    let (events_tx, events) = mpsc::channel(256);
    let mut events = acked(events);
    let (signed_in, ins, outs) = quiet();
    let handle = claude_code::spawn(
        settings(&fake.program, cwd.path(), None),
        Vec::new(),
        events_tx,
        signed_in,
    );
    handle.send(user("m1", "What is in a.txt?")).await.unwrap();
    let seen = turn(&mut events).await;

    let items = persisted(&seen);
    assert!(
        matches!(items[0], Item::Message(m) if m.role == Role::User && m.id.as_deref() == Some("m1"))
    );
    let Item::Message(first) = items[1] else {
        panic!("{:?}", items[1])
    };
    assert_eq!(first.id.as_deref(), Some("cc-msg_1-0"));
    assert!(matches!(&first.content[0], Content::OutputText { text, .. } if text == "Reading it."));
    assert!(
        matches!(items[2], Item::FunctionCall(c) if c.call_id == "toolu_1" && c.name == "Read" && c.arguments.contains("a.txt"))
    );
    assert!(
        matches!(items[3], Item::FunctionCallOutput(o) if o.call_id == "toolu_1" && o.output == "hello" && !o.is_error)
    );
    let Item::Message(last) = items[4] else {
        panic!("{:?}", items[4])
    };
    assert_eq!(last.id.as_deref(), Some("cc-msg_2-0"));
    assert_eq!(items.len(), 5, "a subagent's words stay out: {items:?}");

    // Streamed text lands on the item recorded whole.
    let deltas: String = seen
        .iter()
        .filter_map(|event| match event {
            Event::TextDelta { item_id, delta } if item_id == "cc-msg_1-0" => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(deltas, "Reading it.");
    assert!(
        seen.iter()
            .any(|e| matches!(e, Event::Accepted(id) if id == "m1"))
    );
    assert!(
        seen.iter().any(
            |e| matches!(e, Event::Delivered { input_id } if input_id.as_deref() == Some("m1"))
        )
    );
    assert!(seen.iter().any(|e| matches!(
        e,
        Event::Reply { input_id, item_id } if input_id.as_deref() == Some("m1") && item_id == "cc-msg_2-0"
    )));
    assert!(
        seen.iter()
            .any(|e| matches!(e, Event::Usage(u) if u.total_tokens == 148))
    );
    assert!(matches!(seen.last(), Some(Event::Status(Status::Idle))));
    assert!(!handle.is_busy());
    assert_eq!(
        (ins.load(Ordering::SeqCst), outs.load(Ordering::SeqCst)),
        (1, 0)
    );

    // It started a new session for the thread, with its model and
    // instructions, and read the message as stream-json.
    let args = std::fs::read_to_string(&fake.args).unwrap();
    let args: Vec<&str> = args.lines().collect();
    let session = claude_code::session_id("thread-1");
    assert!(
        args.windows(2)
            .any(|w| w == ["--session-id", session.as_str()])
    );
    assert!(args.windows(2).any(|w| w == ["--model", "opus"]));
    assert!(
        args.windows(2)
            .any(|w| w == ["--append-system-prompt", "Answer briefly."])
    );
    assert!(
        args.windows(2)
            .any(|w| w == ["--permission-mode", "bypassPermissions"])
    );
    let sent: serde_json::Value =
        serde_json::from_str(std::fs::read_to_string(&fake.stdin).unwrap().trim()).unwrap();
    assert_eq!(sent["type"], "user");
    assert_eq!(sent["message"]["content"][0]["text"], "What is in a.txt?");

    // The next message goes to the same process.
    handle.send(user("m2", "Thanks")).await.unwrap();
    let seen = turn(&mut events).await;
    assert!(matches!(seen.last(), Some(Event::Status(Status::Idle))));
    assert_eq!(
        std::fs::read_to_string(&fake.stdin)
            .unwrap()
            .lines()
            .count(),
        2
    );
    handle.kill();
    tokio::time::timeout(Duration::from_secs(10), handle.exited())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_signed_out_claude_code_asks_the_user_to_sign_in() {
    let fake = fake(SIGNED_OUT, None);
    let cwd = tempfile::TempDir::new().unwrap();
    let (events_tx, events) = mpsc::channel(256);
    let mut events = acked(events);
    let (signed_in, ins, outs) = quiet();
    let handle = claude_code::spawn(
        settings(&fake.program, cwd.path(), None),
        Vec::new(),
        events_tx,
        signed_in,
    );
    handle.send(user("m1", "hi")).await.unwrap();
    let seen = turn(&mut events).await;
    assert!(matches!(seen.last(), Some(Event::Status(Status::Failed))));
    assert_eq!(
        (ins.load(Ordering::SeqCst), outs.load(Ordering::SeqCst)),
        (0, 1)
    );
    // The sign-in card says it; no raw error joins the thread.
    assert!(
        !seen.iter().any(|e| matches!(e, Event::Error(_))),
        "{seen:?}"
    );
    handle.kill();
}

#[tokio::test]
async fn a_missing_claude_code_fails_the_turn_with_how_to_install_it() {
    let cwd = tempfile::TempDir::new().unwrap();
    let (events_tx, events) = mpsc::channel(256);
    let mut events = acked(events);
    let (signed_in, _, _) = quiet();
    let handle = claude_code::spawn(
        settings(&cwd.path().join("no-such-claude"), cwd.path(), None),
        Vec::new(),
        events_tx,
        signed_in,
    );
    handle.send(user("m1", "hi")).await.unwrap();
    let seen = turn(&mut events).await;
    assert!(matches!(seen.last(), Some(Event::Status(Status::Failed))));
    assert!(
        seen.iter()
            .any(|e| matches!(e, Event::Error(text) if text.contains("code.claude.com"))),
        "{seen:?}"
    );
    handle.kill();
}

#[tokio::test]
async fn stop_ends_the_running_turn_and_the_next_message_resumes() {
    let fake = fake(TURN, Some(30));
    let cwd = tempfile::TempDir::new().unwrap();
    let home = tempfile::TempDir::new().unwrap();
    let (events_tx, events) = mpsc::channel(256);
    let mut events = acked(events);
    let (signed_in, _, _) = quiet();
    let handle = claude_code::spawn(
        settings(&fake.program, cwd.path(), Some(home.path().to_owned())),
        Vec::new(),
        events_tx,
        signed_in,
    );
    handle.send(user("m1", "hi")).await.unwrap();
    // Wait for the message to reach the stand-in, then stop.
    for _ in 0..200 {
        if fake.stdin.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(handle.is_busy());
    handle.stop();
    let seen = turn(&mut events).await;
    assert!(matches!(seen.last(), Some(Event::Status(Status::Stopped))));
    assert!(!handle.is_busy());

    // Claude Code recorded the session meanwhile: the next process resumes it.
    let session = claude_code::session_id("thread-1");
    let project = home.path().join("projects").join("-w");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(project.join(format!("{session}.jsonl")), "{}\n").unwrap();
    std::fs::remove_file(&fake.stdin).unwrap();
    handle.send(user("m2", "again")).await.unwrap();
    for _ in 0..200 {
        if fake.stdin.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let args = std::fs::read_to_string(&fake.args).unwrap();
    assert!(
        args.lines()
            .collect::<Vec<_>>()
            .windows(2)
            .any(|w| w == ["--resume", session.as_str()])
    );
    handle.kill();
}

#[test]
fn a_thread_s_session_id_is_a_stable_uuid() {
    let one = claude_code::session_id("thread-1");
    assert_eq!(one, claude_code::session_id("thread-1"));
    assert_ne!(one, claude_code::session_id("thread-2"));
    let parsed = uuid::Uuid::parse_str(&one).unwrap();
    assert_eq!(parsed.get_version_num(), 4);
}

#[test]
fn read_only_threads_start_in_plan_mode() {
    let mut settings = settings(Path::new("claude"), Path::new("/w"), None);
    settings.read_only = true;
    settings.model = "default".to_owned();
    let args = claude_code::arguments(&settings, "s", true);
    assert!(args.windows(2).any(|w| w == ["--permission-mode", "plan"]));
    assert!(args.windows(2).any(|w| w == ["--effort", "high"]));
    assert!(args.windows(2).any(|w| w == ["--resume", "s"]));
    assert!(!args.contains(&"--model".to_owned()));
    assert!(!args.iter().any(|s| s.contains("bypassPermissions")));
    settings.google = true;
    let args = claude_code::arguments(&settings, "s", false);
    assert!(args.windows(2).any(|w| w == ["--mode", "plan"]));
    assert!(!args.iter().any(|s| s.contains("skip-permissions")));
}

#[test]
fn a_thread_another_model_began_carries_its_conversation() {
    let mut answer = Item::user_text("x");
    if let Item::Message(message) = &mut answer {
        message.role = Role::Assistant;
        message.content = vec![Content::output_text("It is 4.")];
    }
    let carried =
        claude_code::carried_history(&[Item::user_text("What is 2 + 2?"), answer]).unwrap();
    assert!(carried.contains("User: What is 2 + 2?\n\nAssistant: It is 4."));
    assert_eq!(claude_code::carried_history(&[]), None);
}

#[tokio::test]
async fn antigravity_delivers_the_task_and_records_the_cli_response() {
    let fake = fake(
        r#"{"event":"result","result":{"status":"SUCCESS","conversation_id":"c1","response":"Found the regression."}}
"#,
        None,
    );
    let cwd = tempfile::TempDir::new().unwrap();
    let home = tempfile::TempDir::new().unwrap();
    let mut opts = settings(&fake.program, cwd.path(), Some(home.path().to_owned()));
    let script = std::fs::read_to_string(&fake.program).unwrap().replace(
        "$CLAUDE_CONFIG_DIR",
        "$HOME/$AGY_CLI_FORCE_FILE_TOKEN_STORAGE",
    );
    std::fs::write(&fake.program, script).unwrap();
    opts.google = true;
    opts.model = "gemini-test".into();
    let (tx, rx) = mpsc::channel(256);
    let mut events = acked(rx);
    let handle = claude_code::spawn(opts, Vec::new(), tx, quiet().0);
    handle.send(user("m1", "Review the patch")).await.unwrap();
    let seen = turn(&mut events).await;
    let profile = std::fs::read_to_string(fake._dir.path().join("profile")).unwrap();
    assert_eq!(Path::new(&profile), home.path().join("1"));
    assert!(
        std::fs::read_to_string(&fake.args)
            .unwrap()
            .lines()
            .any(|s| s == "--dangerously-skip-permissions")
    );
    let sent: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(fake.stdin).unwrap()).unwrap();
    assert_eq!(sent["event"], "user");
    assert!(
        sent["message"]["content"]
            .as_str()
            .unwrap()
            .ends_with("Review the patch")
    );
    assert!(
        std::fs::read_to_string(fake.args)
            .unwrap()
            .contains("--model\ngemini-test\n")
    );
    assert!(persisted(&seen).iter().any(|item| matches!(item,
        Item::Message(m) if m.role == Role::Assistant && matches!(&m.content[0],
        Content::OutputText {text, ..} if text == "Found the regression."))));
}

#[derive(Default)]
pub(crate) struct TestHost {
    pending: std::sync::atomic::AtomicBool,
    approval: tokio::sync::Notify,
}

impl crate::Host for TestHost {
    fn specs(&self) -> Vec<crate::Spec> {
        vec![crate::Spec {
            name: "warp".into(),
            description: "Manage threads".into(),
            parameters: serde_json::json!({"type":"object"}),
            class: crate::Class::Record,
        }]
    }
    fn call<'a>(
        &'a self,
        name: &'a str,
        args: serde_json::Value,
        input: Option<&'a str>,
    ) -> crate::tools::BoxFuture<'a, anyhow::Result<serde_json::Value>> {
        Box::pin(async move { Ok(serde_json::json!([name, args, input])) })
    }
    fn policy(&self) -> crate::Policy {
        crate::Policy {
            shell: crate::Auto::Ask,
            ..Default::default()
        }
    }
    fn approve<'a>(&'a self, request: crate::Approval) -> crate::tools::BoxFuture<'a, bool> {
        Box::pin(async move {
            if request.tool == "Claude Code · Read" {
                self.approval.notify_one();
                return std::future::pending().await;
            }
            false
        })
    }
    fn has_updates(&self) -> anyhow::Result<bool> {
        Ok(self.pending.load(Ordering::SeqCst))
    }
    fn updates(&self) -> anyhow::Result<Vec<Item>> {
        assert!(self.pending.swap(false, Ordering::SeqCst));
        Ok(vec![Item::developer_text(
            "Child finished its assigned work.",
        )])
    }
}

#[tokio::test]
async fn peer_wake_delivers_the_inbox_and_stop_cancels_a_pending_prompt() {
    let fake = fake(TURN, None);
    let script = r#"#!/bin/sh
read -r init
read -r update
printf '%s' "$update" > update.json
echo '{"type":"control_request","request_id":"one","request":{"subtype":"can_use_tool","tool_name":"Read","input":{"file_path":"file"}}}'
read -r response
"#;
    std::fs::write(&fake.program, script).unwrap();
    let cwd = tempfile::TempDir::new().unwrap();
    let mut opts = settings(&fake.program, cwd.path(), None);
    let host = Arc::new(TestHost::default());
    host.pending.store(true, Ordering::SeqCst);
    opts.host = Some(host.clone());
    let (tx, rx) = mpsc::channel(256);
    let mut events = acked(rx);
    let handle = claude_code::spawn(opts, vec![], tx, quiet().0);
    handle.send(Input::PeerWake).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), host.approval.notified())
        .await
        .unwrap();
    let update: serde_json::Value =
        serde_json::from_slice(&std::fs::read(cwd.path().join("update.json")).unwrap()).unwrap();
    assert_eq!(
        update["message"]["content"][0]["text"],
        "Child finished its assigned work."
    );
    handle.stop();
    assert!(matches!(
        turn(&mut events).await.last(),
        Some(Event::Status(Status::Stopped))
    ));
}
