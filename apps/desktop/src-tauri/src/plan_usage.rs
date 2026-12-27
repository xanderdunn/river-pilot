//! Explicit local CLI login and quota checks. Return only normalized limits.
//! No OAuth credentials, raw CLI output or transcripts cross the UI boundary.
use river_pilot_harness::environment::{self, Leftovers};
use serde_json::{Value, json};
use std::{
    io::{Seek, Write},
    path::Path,
    time::Duration,
};

fn windows(google: bool, report: &Value) -> Vec<Value> {
    let mut rows = Vec::new();
    let mut add = |label: String, left: f64, reset: &Value| {
        if (0.0..=100.0).contains(&left) {
            let reset = reset.as_str().filter(|s| !s.starts_with("1970-"));
            rows.push(json!({"label":label,"remaining":(left*10.).round()/10.,"reset":reset}));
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
                            add(format!("{name} · {period}"), left * 100., &b["reset_time"]);
                        }
                    }
                }
            }
        }
    } else if let Some(limits) = report
        .pointer("/response/response/rate_limits")
        .and_then(Value::as_object)
    {
        for (key, limit) in limits {
            if key == "extra_usage" {
                continue;
            }
            if let Some(used) = limit["utilization"].as_f64() {
                let label = match key.as_str() {
                    "five_hour" => "5 hours".into(),
                    "seven_day" => "Weekly".into(),
                    _ => key.replace('_', " "),
                };
                add(label, 100. - used, &limit["resets_at"]);
            }
        }
    }
    rows
}

#[tauri::command]
pub async fn local_plan(google: bool, profile: String, login: bool) -> Result<Vec<Value>, String> {
    let dir = (profile != "default").then(|| Path::new(&profile));
    if dir.is_some_and(|d| !d.is_absolute() || !d.is_dir()) {
        return Err("Choose an existing absolute profile folder.".into());
    }
    let program = if google { "agy" } else { "claude" };
    let mut command = environment::grouped(program)
        .await
        .map_err(|_| format!("Install {program} first."))?;
    river_pilot_harness::claude_code::configure_account(&mut command, google, dir);
    let cwd = tempfile::tempdir().map_err(|_| "Could not prepare the account check.")?;
    command.current_dir(cwd.path());
    if login {
        if !google {
            command.arg("auth");
        }
        command.arg("login");
    } else if google {
        command.args(["usage", "--json"]);
    } else {
        // The Claude CLI's SDK control request reads plan windows without a user turn.
        let mut input = tempfile::tempfile().map_err(|_| "Could not prepare the usage check.")?;
        let request =
            json!({"type":"control_request","request_id":"plan","request":{"subtype":"get_usage"}});
        writeln!(input, "{request}")
            .and_then(|()| input.rewind())
            .map_err(|_| "Could not prepare the usage check.")?;
        command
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
    }
    let out = command
        .output(
            Some(Duration::from_secs(if login { 180 } else { 25 })),
            Leftovers::Kill,
        )
        .await
        .map_err(|_| format!("Could not run {program}. Check its installation and sign-in."))?;
    if !out.status.success() {
        return Err(if login {
            "Sign-in did not finish. Run the login command in Terminal."
        } else {
            "No limits available. Check sign-in and try again."
        }
        .into());
    }
    if login {
        return Ok(vec![]);
    }
    let report = if google {
        serde_json::from_slice(&out.stdout).ok()
    } else {
        out.stdout
            .split(|b| *b == b'\n')
            .filter_map(|line| serde_json::from_slice::<Value>(line).ok())
            .find(|v| v["type"] == "control_response" && v["response"]["request_id"] == "plan")
    };
    Ok(windows(
        google,
        &report.ok_or("Could not read the CLI usage report.")?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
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
        assert_eq!(rows[0]["remaining"], 72.5);
        assert_eq!(rows[1]["remaining"], 0.);
        assert_ne!(rows[0]["label"], rows[1]["label"]);
    }
    #[test]
    fn converts_claude_utilization_without_treating_extra_spend_as_quota() {
        let rows = windows(
            false,
            &json!({"response":{"response":{"rate_limits":{"five_hour":{"utilization":13.5},"extra_usage":{"utilization":10},"seven_day":null}}}}),
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["remaining"], 86.5);
    }
}
