//! Permission policy loading, evaluation, and approval-gate helpers for the engine.

use a2all_core::{HarnessCapability, TurnEvent};
use a2all_plugin::permission::{
    action_from_tool_call, redact_secrets, Action, ActionKind, AuditRecord, Effect,
    PermissionPolicy, PolicyError, Rule,
};
use serde_json::{json, Value};
use std::path::Path;
use tokio::sync::oneshot;

/// Environment variable specifying inline policy JSON (starting with `{`) or a policy file path.
pub const POLICY_ENV: &str = "A2ALL_POLICY";
/// Honest capability name declared by drivers that can block tool calls before execution.
pub const TOOL_INTERPOSE_CAP: &str = "tool_interpose";
/// Reported `policy_mode` when the driver declares `tool_interpose: true`.
pub const POLICY_MODE_ENFORCE: &str = "enforce";
/// Reported `policy_mode` when tools run inside the driver CLI without pre-execution interposition.
pub const POLICY_MODE_AUDIT_ONLY: &str = "audit_only";

/// In-memory handle for a paused turn awaiting `approval.resolve`.
pub struct PendingApproval {
    pub sender: oneshot::Sender<bool>,
    pub turn_id: String,
}

/// Derive the honest policy enforcement mode from a driver's declared capabilities.
pub fn policy_mode_for_caps(caps: &[HarnessCapability]) -> &'static str {
    if caps
        .iter()
        .any(|c| c.name == TOOL_INTERPOSE_CAP && c.supported)
    {
        POLICY_MODE_ENFORCE
    } else {
        POLICY_MODE_AUDIT_ONLY
    }
}

/// Default workspace-confined policy: allow `read_file` inside the workspace,
/// `ask` for `write_file`/`run_command`/`network` (built-in guards still deny
/// `..`, outside paths, symlink escapes, and dangerous commands).
pub fn default_policy(workspace_root: &Path) -> Result<PermissionPolicy, PolicyError> {
    PermissionPolicy::new(
        workspace_root,
        vec![Rule {
            id: "default:allow-workspace-read".into(),
            kind: Some(ActionKind::ReadFile),
            pattern: Some("**".into()),
            effect: Effect::Allow,
            reason: Some("allow reading files inside workspace".into()),
        }],
        Effect::Ask,
    )
}

/// Fail-closed fallback policy used when configured policy JSON cannot be loaded.
pub fn fail_closed_policy(workspace_root: &Path) -> Result<PermissionPolicy, PolicyError> {
    PermissionPolicy::new(workspace_root, Vec::new(), Effect::Ask)
}

/// Load a policy from `A2ALL_POLICY` (inline JSON or file path), then
/// `<config_dir>/policy.json`, falling back to [`default_policy`].
///
/// Parse/IO errors on an explicit policy source log an error and fail closed
/// to [`fail_closed_policy`] rather than disabling policy checks.
pub fn load_policy(config_dir: &Path, workspace_root: &Path) -> Option<PermissionPolicy> {
    if let Ok(raw) = std::env::var(POLICY_ENV) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return load_policy_from_spec(trimmed, workspace_root);
        }
    }
    let path = config_dir.join("policy.json");
    if path.exists() {
        return load_policy_from_file(&path, workspace_root);
    }
    match default_policy(workspace_root) {
        Ok(policy) => Some(policy),
        Err(err) => {
            tracing::warn!(error = %err, "failed to initialize default permission policy");
            None
        }
    }
}

fn load_policy_from_spec(spec: &str, workspace_root: &Path) -> Option<PermissionPolicy> {
    if spec.starts_with('{') {
        match PermissionPolicy::from_json(spec) {
            Ok(policy) => Some(policy),
            Err(err) => {
                tracing::error!(error = %err, "invalid A2ALL_POLICY JSON; failing closed");
                fail_closed_policy(workspace_root).ok()
            }
        }
    } else {
        load_policy_from_file(Path::new(spec), workspace_root)
    }
}

fn load_policy_from_file(path: &Path, workspace_root: &Path) -> Option<PermissionPolicy> {
    let contents = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(err) => {
            tracing::error!(
                path = %path.display(),
                error = %err,
                "failed to read policy file; failing closed"
            );
            return fail_closed_policy(workspace_root).ok();
        }
    };
    match PermissionPolicy::from_json(&contents) {
        Ok(policy) => Some(policy),
        Err(err) => {
            tracing::error!(
                path = %path.display(),
                error = %err,
                "invalid policy file JSON; failing closed"
            );
            fail_closed_policy(workspace_root).ok()
        }
    }
}

/// Map a `ToolCall` event to an [`Action`] and evaluate it with secret redaction.
/// Unrecognized tool names fall back to a synthetic `run_command` target so they
/// cannot silently bypass policy evaluation.
pub fn evaluate_tool_call(
    policy: &PermissionPolicy,
    name: &str,
    input: &Value,
) -> (String, AuditRecord) {
    let safe_name = crate::redact_for_log(&redact_secrets(name));
    let action = action_from_tool_call(name, input)
        .unwrap_or_else(|| Action::new(ActionKind::RunCommand, format!("tool:{safe_name}")));
    let mut rec = policy.evaluate_audited(&action);
    rec.action.target = crate::redact_for_log(&rec.action.target);
    rec.decision = match rec.decision {
        a2all_plugin::permission::Decision::Ask(r) => {
            a2all_plugin::permission::Decision::Ask(crate::redact_for_log(&r))
        }
        a2all_plugin::permission::Decision::Deny(r) => {
            a2all_plugin::permission::Decision::Deny(crate::redact_for_log(&r))
        }
        d => d,
    };
    (safe_name, rec)
}

pub fn action_kind_str(kind: ActionKind) -> &'static str {
    match kind {
        ActionKind::ReadFile => "read_file",
        ActionKind::WriteFile => "write_file",
        ActionKind::RunCommand => "run_command",
        ActionKind::Network => "network",
    }
}

#[allow(clippy::too_many_arguments)]
pub fn approval_required_event(
    approval_id: &str,
    session_id: i64,
    turn_id: &str,
    harness_id: &str,
    tool_name: &str,
    action_kind: &str,
    target: &str,
    reason: &str,
    rule_id: Option<&str>,
    policy_mode: &str,
) -> TurnEvent {
    TurnEvent::Progress {
        stage: "approval_required".to_string(),
        detail: json!({
            "id": approval_id,
            "session_id": session_id,
            "turn_id": turn_id,
            "harness_id": harness_id,
            "tool_name": tool_name,
            "action_kind": action_kind,
            "target": target,
            "reason": reason,
            "rule_id": rule_id,
            "policy_mode": policy_mode,
        })
        .to_string(),
    }
}

pub fn approval_resolved_event(
    approval_id: &str,
    allowed: bool,
    status: &str,
    policy_mode: &str,
) -> TurnEvent {
    TurnEvent::Progress {
        stage: "approval_resolved".to_string(),
        detail: json!({
            "id": approval_id,
            "allowed": allowed,
            "status": status,
            "policy_mode": policy_mode,
        })
        .to_string(),
    }
}

pub fn policy_denied_event(
    tool_name: &str,
    action_kind: &str,
    target: &str,
    reason: &str,
    rule_id: Option<&str>,
    policy_mode: &str,
) -> TurnEvent {
    TurnEvent::Progress {
        stage: "policy_denied".to_string(),
        detail: json!({
            "tool_name": tool_name,
            "action_kind": action_kind,
            "target": target,
            "reason": reason,
            "rule_id": rule_id,
            "policy_mode": policy_mode,
        })
        .to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use a2all_plugin::permission::Decision;

    fn temp_ws(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "a2all-policy-test-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn default_policy_allows_read_asks_others_and_denies_escapes() {
        let ws = temp_ws("default");
        let p = default_policy(&ws).unwrap();
        assert_eq!(
            p.evaluate(&Action::new(ActionKind::ReadFile, "src/main.rs")),
            Decision::Allow
        );
        assert!(matches!(
            p.evaluate(&Action::new(ActionKind::WriteFile, "src/main.rs")),
            Decision::Ask(_)
        ));
        assert!(matches!(
            p.evaluate(&Action::new(ActionKind::RunCommand, "echo hi")),
            Decision::Ask(_)
        ));
        assert!(matches!(
            p.evaluate(&Action::new(ActionKind::Network, "https://example.com")),
            Decision::Ask(_)
        ));
        assert!(matches!(
            p.evaluate(&Action::new(ActionKind::ReadFile, "../secret")),
            Decision::Deny(_)
        ));
        assert!(matches!(
            p.evaluate(&Action::new(ActionKind::RunCommand, "rm -rf /")),
            Decision::Deny(_)
        ));
        let _ = std::fs::remove_dir_all(&ws);
    }

    #[test]
    fn load_policy_from_file_and_fail_closed_on_invalid_json() {
        let ws = temp_ws("ws");
        let cfg = temp_ws("cfg");
        let canonical = ws.canonicalize().unwrap();
        std::fs::write(
            cfg.join("policy.json"),
            json!({
                "workspace_root": canonical,
                "default": "ask",
                "rules": [{
                    "id": "allow-echo",
                    "kind": "run_command",
                    "pattern": "echo *",
                    "effect": "allow"
                }]
            })
            .to_string(),
        )
        .unwrap();
        let loaded = load_policy_from_file(&cfg.join("policy.json"), &ws).unwrap();
        assert_eq!(
            loaded.evaluate(&Action::new(ActionKind::RunCommand, "echo ok")),
            Decision::Allow
        );

        std::fs::write(cfg.join("policy.json"), "{not valid json").unwrap();
        let fallback = load_policy_from_file(&cfg.join("policy.json"), &ws).unwrap();
        assert!(matches!(
            fallback.evaluate(&Action::new(ActionKind::ReadFile, "a.txt")),
            Decision::Ask(_)
        ));

        let _ = std::fs::remove_dir_all(&ws);
        let _ = std::fs::remove_dir_all(&cfg);
    }

    #[test]
    fn policy_mode_reflects_tool_interpose_capability() {
        assert_eq!(policy_mode_for_caps(&[]), POLICY_MODE_AUDIT_ONLY);
        assert_eq!(
            policy_mode_for_caps(&[HarnessCapability {
                name: TOOL_INTERPOSE_CAP.into(),
                supported: false,
            }]),
            POLICY_MODE_AUDIT_ONLY
        );
        assert_eq!(
            policy_mode_for_caps(&[HarnessCapability {
                name: TOOL_INTERPOSE_CAP.into(),
                supported: true,
            }]),
            POLICY_MODE_ENFORCE
        );
    }
}
