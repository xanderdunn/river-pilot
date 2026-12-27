//! Explicit local CLI login and quota checks. Return only normalized limits.
//! No OAuth credentials, raw CLI output or transcripts cross the UI boundary.
use river_pilot_harness::environment::{self, Leftovers};
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path, sync::LazyLock, time::Duration};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::oneshot;

type PendingLogins = HashMap<(bool, String), oneshot::Sender<()>>;

// Replacing a sender cancels just this profile's old CLI and callback listener.
// Dropping the grouped output future ends its process group.
fn begin_login(google: bool, profile: &str) -> oneshot::Receiver<()> {
    static PENDING: LazyLock<parking_lot::Mutex<PendingLogins>> = LazyLock::new(Default::default);
    let (sender, cancelled) = oneshot::channel();
    let mut pending = PENDING.lock();
    pending.retain(|_, active| !active.is_closed());
    pending.insert((google, profile.to_owned()), sender);
    cancelled
}

fn windows(google: bool, report: &Value) -> Vec<Value> {
    let mut rows = Vec::new();
    let mut add = |id: &str, label: String, left: f64, reset: &Value| {
        if (0.0..=100.0).contains(&left) {
            let reset = reset.as_str().filter(|s| !s.starts_with("1970-"));
            let remaining = (left * 10.).round() / 10.;
            rows.push(json!({"id":id, "label":label,"remainingPercent":remaining,"usedPercent":100.-remaining,"resetsAt":reset}));
        }
    };
    if google {
        if let Some(groups) = report
            .pointer("/command/data/groups")
            .and_then(Value::as_array)
        {
            for group in groups {
                let name = group["name"].as_str().unwrap_or("Antigravity");
                if let Some(buckets) = group["buckets"].as_array() {
                    for b in buckets {
                        if let Some(left) = b["remaining_fraction"].as_f64() {
                            let period = b["window"].as_str().unwrap_or("limit");
                            // Reuse the same compact 5h / 7d labels as other plans.
                            let id = match b["id"].as_str() {
                                Some("gemini-5h") => "five_hour".to_owned(),
                                Some("gemini-weekly") => "seven_day".to_owned(),
                                _ => format!("{name}-{period}"),
                            };
                            add(
                                &id,
                                format!("{name} · {period}"),
                                left * 100.,
                                &b["reset_time"],
                            );
                        }
                    }
                }
            }
        }
        rows.sort_by_key(|row| match row["id"].as_str() {
            Some("five_hour") => 0,
            Some("seven_day") => 1,
            _ => 2,
        });
    } else if let Some(limits) = report.as_object() {
        for (key, label) in [("five_hour", "5-hour"), ("seven_day", "Weekly")] {
            if let Some(limit) = limits.get(key)
                && let Some(used) = limit["utilization"].as_f64()
            {
                add(key, label.to_owned(), 100. - used, &limit["resets_at"]);
            }
        }
        for (key, limit) in limits {
            if let Some(suffix) = key.strip_prefix("seven_day_")
                && let Some(used) = limit["utilization"].as_f64()
            {
                add(
                    key,
                    format!("Weekly · {}", suffix.replace('_', " ")),
                    100. - used,
                    &limit["resets_at"],
                );
            }
        }
        if let Some(scoped) = report["model_scoped"].as_array() {
            for (index, limit) in scoped.iter().enumerate() {
                if let (Some(label), Some(used)) = (
                    limit["display_name"].as_str(),
                    limit["utilization"].as_f64(),
                ) {
                    add(
                        &format!("model-{index}"),
                        label.to_owned(),
                        100. - used,
                        &limit["resets_at"],
                    );
                }
            }
        }
    }
    rows
}

// agy usage reports quota buckets only. ACP returns the signed-in plan on
// session/new. No prompts, workspace files, MCP servers or login requests.
async fn read_tier(
    mut input: impl AsyncWrite + Unpin,
    output: impl AsyncBufRead + Unpin,
    cwd: &Path,
) -> Option<String> {
    let mut lines = output.lines();
    let requests = [
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}),
        json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":cwd.to_str()?,"mcpServers":[]}}),
    ];
    for request in requests {
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .ok()?;
        input.flush().await.ok()?;
        loop {
            let line = lines.next_line().await.ok()??;
            let reply: Value = serde_json::from_str(&line).ok()?;
            if reply["id"] != request["id"] || reply.get("method").is_some() {
                continue;
            }
            let result = reply.get("result")?;
            if request["method"] == "session/new" {
                return result
                    .pointer("/_meta/antigravity/tier/name")?
                    .as_str()
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned);
            }
            if result
                .pointer("/agentCapabilities/_meta/antigravity/tier")?
                .as_bool()?
            {
                break;
            }
            return None;
        }
    }
    None
}

async fn google_tier(dir: Option<&Path>, cwd: &Path) -> Option<String> {
    use std::process::Stdio;
    // A fresh data directory keeps the empty ACP session out of the user's
    // conversation list. The selected profile still owns authentication.
    let home = dir
        .map(Path::to_path_buf)
        .unwrap_or_else(river_pilot_core::instance::home_dir);
    let data = tempfile::Builder::new()
        .prefix("pilot-tier-")
        .tempdir_in(home.join(".gemini"))
        .ok()?;
    let mut command = environment::grouped("agy").await.ok()?;
    river_pilot_harness::claude_code::configure_account(&mut command, true, dir);
    let mut child = command
        .current_dir(cwd)
        .args([
            "acp",
            "--stdio",
            "--disable-telemetry",
            "--include-default-customizations=false",
            "--app-data-dir",
        ])
        .arg(data.path().file_name()?)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn(Leftovers::Kill)
        .ok()?;
    let plan = read_tier(
        child.take_stdin()?,
        BufReader::new(child.take_stdout()?),
        cwd,
    )
    .await;
    let _ = child.end().await;
    plan
}

#[tauri::command]
pub async fn local_plan(google: bool, profile: String, login: bool) -> Result<Value, String> {
    if !google && !login {
        let info = river_pilot_core::claude_code::query(&profile, true)
            .await
            .map_err(|_| "Could not check Claude Code. Check the CLI and profile folder.")?;
        return Ok(
            json!({"windows":windows(false,&info.usage),"signedOut":info.signed_out,"plan":info.plan,"modelNames":info.model_names}),
        );
    }
    let dir = (profile != "default").then(|| Path::new(&profile));
    if dir.is_some_and(|d| !d.is_absolute() || !d.is_dir()) {
        return Err("Choose an existing absolute profile folder.".into());
    }
    let cancelled = login.then(|| begin_login(google, &profile));
    let program = if google { "agy" } else { "claude" };
    let mut command = environment::grouped(program)
        .await
        .map_err(|_| format!("Install {program} first."))?;
    river_pilot_harness::claude_code::configure_account(&mut command, google, dir);
    let cwd = tempfile::tempdir().map_err(|_| "Could not prepare the account check.")?;
    command.current_dir(cwd.path());
    if let Some(cancelled) = cancelled {
        if google {
            command.arg("login");
        } else {
            command.args(["auth", "login", "--claudeai"]);
            // Ask macOS to open the default browser even from a GUI launch.
            #[cfg(target_os = "macos")]
            command.env("BROWSER", "/usr/bin/open");
        }
        let result = tokio::select! {
            biased;
            _ = cancelled => return Err("Sign-in restarted.".into()),
            result = command.output(Some(Duration::from_secs(180)), Leftovers::Kill) => result,
        };
        if result.is_ok_and(|out| out.status.success()) {
            return Ok(Value::Null);
        }
        return Err("Sign-in did not finish. Try signing in again.".into());
    }
    command.args(["usage", "--json"]);
    // A missing tier must never hide a valid quota reading.
    let (usage, tier) = tokio::join!(
        command.output(Some(Duration::from_secs(25)), Leftovers::Kill),
        tokio::time::timeout(Duration::from_secs(8), google_tier(dir, cwd.path())),
    );
    let out = usage.map_err(|_| "Could not check Antigravity usage.")?;
    if !out.status.success() {
        return Err("No limits available. Check sign-in and try again.".into());
    }
    let report =
        serde_json::from_slice(&out.stdout).map_err(|_| "Could not read the CLI usage report.")?;
    Ok(json!({"windows":windows(true,&report), "plan": tier.ok().flatten()}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn reads_the_session_tier_and_skips_notifications() {
        let replies =
            br#"{"id":1,"result":{"agentCapabilities":{"_meta":{"antigravity":{"tier":true}}}}}
{"method":"session/update","params":{}}
{"id":2,"result":{"_meta":{"antigravity":{"tier":{"name":"Google AI Pro"}}}}}
"#;
        let mut input = Vec::new();
        let plan = read_tier(&mut input, &replies[..], Path::new("/scratch")).await;
        assert_eq!(plan.as_deref(), Some("Google AI Pro"));
        let requests: Vec<Value> = serde_json::Deserializer::from_slice(&input)
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1]["params"]["cwd"], "/scratch");
        assert_eq!(requests[1]["method"], "session/new");
    }

    #[tokio::test]
    async fn skips_session_creation_when_tier_is_unavailable() {
        let mut input = Vec::new();
        let plan = read_tier(
            &mut input,
            &b"{\"id\":1,\"result\":{}}\n"[..],
            Path::new("/scratch"),
        )
        .await;
        assert_eq!(plan, None);
        assert_eq!(String::from_utf8(input).unwrap().lines().count(), 1);
    }

    #[test]
    fn retry_replaces_only_the_same_login() {
        use oneshot::error::TryRecvError;
        let mut first = begin_login(false, "profile");
        let mut other = begin_login(false, "other");
        let mut google = begin_login(true, "profile");
        let mut next = begin_login(false, "profile");
        assert_eq!(first.try_recv(), Err(TryRecvError::Closed));
        for pending in [&mut other, &mut google, &mut next] {
            assert_eq!(pending.try_recv(), Err(TryRecvError::Empty));
        }
    }
    #[test]
    fn puts_gemini_limits_first_with_distinct_window_ids() {
        let rows = windows(
            true,
            &json!({"command":{"data":{"groups":[
                {"name":"Other","buckets":[{"id":"3p-weekly","window":"weekly","remaining_fraction":0.4}]},
                {"name":"Gemini Models","buckets":[
                    {"id":"gemini-weekly","window":"weekly","remaining_fraction":0.2},
                    {"id":"gemini-5h","window":"5h","remaining_fraction":0.9}
                ]}
            ]}}}),
        );
        assert_eq!(rows[0]["id"], "five_hour");
        assert_eq!(rows[0]["remainingPercent"], 90.);
        assert_eq!(rows[1]["id"], "seven_day");
        assert_eq!(rows[1]["remainingPercent"], 20.);
        assert_eq!(rows[2]["label"], "Other · weekly");
    }

    #[test]
    fn separates_google_pools_and_distinguishes_zero_from_missing() {
        let rows = windows(
            true,
            &json!({"command":{"data":{"groups":[
                {"name":"Gemini","buckets":[{"window":"weekly","remaining_fraction":0.725,"reset_time":"2027-01-01T00:00:00Z"},{"window":"5h"}]},
                {"name":"Other","buckets":[{"window":"5h","remaining_fraction":0.0}]}
            ]}}}),
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["remainingPercent"], 72.5);
        assert_eq!(rows[1]["remainingPercent"], 0.);
        assert_ne!(rows[0]["label"], rows[1]["label"]);
    }
    #[test]
    fn converts_claude_utilization_without_treating_extra_spend_as_quota() {
        let rows = windows(
            false,
            &json!({"five_hour":{"utilization":13.5},"extra_usage":{"utilization":10},"seven_day":null,"model_scoped":[{"display_name":"Fable","utilization":100,"resets_at":"2027-01-01T00:00:00Z"}]}),
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1]["label"], "Fable");
        assert_eq!(rows[1]["remainingPercent"], 0.);
        assert_eq!(rows[1]["resetsAt"], "2027-01-01T00:00:00Z");
        assert_eq!(rows[0]["remainingPercent"], 86.5);
    }
}
