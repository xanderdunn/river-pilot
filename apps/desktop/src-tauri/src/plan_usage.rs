//! Explicit local CLI login and quota checks. Return only normalized limits.
//! No OAuth credentials, raw CLI output or transcripts cross the UI boundary.
use river_pilot_harness::environment::{self, Leftovers};
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path, sync::LazyLock, time::Duration};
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
                            add(
                                &format!("{name}-{period}"),
                                format!("{name} · {period}"),
                                left * 100.,
                                &b["reset_time"],
                            );
                        }
                    }
                }
            }
        }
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
    let out = command
        .args(["usage", "--json"])
        .output(Some(Duration::from_secs(25)), Leftovers::Kill)
        .await
        .map_err(|_| "Could not check Antigravity usage.")?;
    if !out.status.success() {
        return Err("No limits available. Check sign-in and try again.".into());
    }
    let report =
        serde_json::from_slice(&out.stdout).map_err(|_| "Could not read the CLI usage report.")?;
    Ok(json!({"windows":windows(true,&report)}))
}

#[cfg(test)]
mod tests {
    use super::*;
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
