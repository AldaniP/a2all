//! Execution sandbox for subprocess drivers (`ClaudeCodeDriver`, `AcpDriver`).
//!
//! Disabled by default. Enable per-driver via `.with_sandbox(SandboxConfig::enabled())`
//! or globally via `A2ALL_SANDBOX=1`.
//!
//! Layers:
//! 1. Environment scrubbing (all platforms): allowlist `PATH`, `HOME`, `LANG`,
//!    plus [`SandboxConfig::env_allowlist`], never inheriting secret-like names
//!    (`*_KEY`, `*_TOKEN`, `*_SECRET`, `*_PASSWORD`, `*_CREDENTIAL(S)`, etc.).
//! 2. Linux Landlock (`landlock` crate): read-only system dirs + executable path,
//!    read-write `cwd`/workspace (+ optional `tmp` and extra paths), optional
//!    network denial (`ABI::V4+` TCP, `ABI::V10+` UDP). Rulesets are built in
//!    the parent process and enforced in `pre_exec` with no allocations or logs.
//!    If the kernel lacks Landlock support, logs a warning and degrades honestly
//!    (`sandbox` capability reports `false`).
//! 3. Linux POSIX resource limits (`setrlimit` for `RLIMIT_CPU`, `RLIMIT_NOFILE`,
//!    `RLIMIT_AS`), clamped to existing hard limits so unprivileged spawns never
//!    fail with `EPERM`.
//!
//! On macOS and other non-Linux targets, Landlock and rlimits are no-ops and
//! the `sandbox` capability reports `false`.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

/// Environment variable names inherited from the parent process by default.
pub const DEFAULT_ENV_ALLOWLIST: &[&str] = &["PATH", "HOME", "LANG"];

/// Configurable POSIX resource limits applied on Linux via `setrlimit`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceLimits {
    /// CPU time limit in seconds (`RLIMIT_CPU`). `None` leaves inherited limit.
    pub cpu_secs: Option<u64>,
    /// Maximum number of open file descriptors (`RLIMIT_NOFILE`).
    pub nofile: Option<u64>,
    /// Maximum virtual address space in bytes (`RLIMIT_AS`).
    pub address_space_bytes: Option<u64>,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            // Generous defaults so Node/Python/agent CLIs run normally while
            // bounding runaway CPU loops, fd leaks, and unbounded allocations.
            cpu_secs: Some(300),
            nofile: Some(4096),
            address_space_bytes: Some(8 * 1024 * 1024 * 1024),
        }
    }
}

/// Execution sandbox configuration for subprocess drivers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxConfig {
    /// Whether sandboxing is requested.
    pub enabled: bool,
    /// Extra parent environment variable names to inherit through the scrub.
    /// Secret-like names are still refused even if listed here.
    pub env_allowlist: Vec<String>,
    /// Explicit `(name, value)` pairs injected into the child after scrubbing.
    pub env_extra: Vec<(String, String)>,
    /// Extra read-only paths permitted under Landlock.
    pub extra_ro_paths: Vec<PathBuf>,
    /// Extra read-write paths permitted under Landlock.
    pub extra_rw_paths: Vec<PathBuf>,
    /// Whether `/tmp` and `std::env::temp_dir()` are granted read-write access.
    pub allow_tmp: bool,
    /// When true and the running kernel supports Landlock network rules, deny
    /// TCP bind/connect (ABI v4+) and UDP bind/connect/send (ABI v10+).
    pub deny_network: bool,
    /// Resource limits applied in `pre_exec` on Linux.
    pub rlimits: ResourceLimits,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            env_allowlist: Vec::new(),
            env_extra: Vec::new(),
            extra_ro_paths: Vec::new(),
            extra_rw_paths: Vec::new(),
            allow_tmp: true,
            deny_network: false,
            rlimits: ResourceLimits::default(),
        }
    }
}

impl SandboxConfig {
    /// Sandbox enabled with default allowlist, tmp access, and generous rlimits.
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            ..Self::default()
        }
    }

    /// Sandbox explicitly disabled (overrides `A2ALL_SANDBOX=1`).
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Build a config from the `A2ALL_SANDBOX` environment variable.
    pub fn from_env() -> Self {
        let val = std::env::var("A2ALL_SANDBOX").ok();
        Self::from_env_value(val.as_deref())
    }

    /// Pure parser for `A2ALL_SANDBOX` values (`1`, `true`, `yes` enable).
    pub fn from_env_value(val: Option<&str>) -> Self {
        let enabled = matches!(
            val.map(|s| s.trim().to_ascii_lowercase()).as_deref(),
            Some("1" | "true" | "yes")
        );
        Self {
            enabled,
            ..Self::default()
        }
    }
}

/// Resolve the effective sandbox config: explicit driver config wins; otherwise
/// read `A2ALL_SANDBOX`.
pub(crate) fn resolve_sandbox(configured: Option<&SandboxConfig>) -> SandboxConfig {
    match configured {
        Some(cfg) => cfg.clone(),
        None => SandboxConfig::from_env(),
    }
}

/// Whether the `sandbox` capability is genuinely enforced for this driver.
///
/// Returns `true` only when sandboxing is requested *and* kernel isolation
/// (Linux Landlock) is supported on the running host.
pub fn sandbox_effective(configured: Option<&SandboxConfig>) -> bool {
    resolve_sandbox(configured).enabled && landlock_supported()
}

/// Probe whether the running kernel supports Linux Landlock enforcement.
/// Always returns `false` on non-Linux platforms (including macOS).
pub fn landlock_supported() -> bool {
    #[cfg(target_os = "linux")]
    {
        static SUPPORTED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *SUPPORTED.get_or_init(linux::probe_landlock)
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

/// Returns `true` for environment variable names that look like credentials or
/// secrets and must never be inherited across the sandbox boundary.
pub fn is_secret_env_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "KEY" | "TOKEN" | "SECRET" | "PASSWORD" | "PASSWD" | "CREDENTIAL" | "CREDENTIALS"
    ) || upper.ends_with("_KEY")
        || upper.ends_with("_TOKEN")
        || upper.ends_with("_SECRET")
        || upper.ends_with("_PASSWORD")
        || upper.ends_with("_PASSWD")
        || upper.ends_with("_CREDENTIAL")
        || upper.ends_with("_CREDENTIALS")
}

/// Filter an inherited environment iterator down to `DEFAULT_ENV_ALLOWLIST`
/// plus `config.env_allowlist`, always dropping secret-like names.
pub fn scrub_env_vars<I>(vars: I, config: &SandboxConfig) -> Vec<(OsString, OsString)>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    vars.into_iter()
        .filter(|(k, _)| {
            let Some(name) = k.to_str() else {
                return false;
            };
            if is_secret_env_name(name) {
                return false;
            }
            DEFAULT_ENV_ALLOWLIST.contains(&name)
                || config.env_allowlist.iter().any(|a| a == name)
        })
        .collect()
}

/// Apply configured sandbox layers (env scrub, rlimits, Landlock) to `cmd`.
///
/// Returns `true` if Landlock kernel enforcement was attached.
pub(crate) fn apply_sandbox(
    cmd: &mut tokio::process::Command,
    configured: Option<&SandboxConfig>,
    cwd: Option<&Path>,
    executable: &str,
    driver_env: &[(String, String)],
) -> bool {
    let cfg = resolve_sandbox(configured);
    if !cfg.enabled {
        return false;
    }

    // 1. Scrub child environment to allowlist; re-apply explicit overrides.
    let kept = scrub_env_vars(std::env::vars_os(), &cfg);
    cmd.env_clear();
    for (k, v) in kept {
        cmd.env(k, v);
    }
    for (k, v) in &cfg.env_extra {
        cmd.env(OsStr::new(k), OsStr::new(v));
    }
    for (k, v) in driver_env {
        cmd.env(OsStr::new(k), OsStr::new(v));
    }

    // 2. Apply Landlock + rlimits on Linux (no-op elsewhere).
    #[cfg(target_os = "linux")]
    {
        linux::apply_linux_isolation(cmd, &cfg, cwd, executable)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (cwd, executable);
        tracing::warn!(
            target: "a2all_harness::sandbox",
            "sandbox requested on non-Linux platform; env scrubbed, OS isolation unavailable"
        );
        false
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use landlock::{
        path_beneath_rules, Access, AccessFs, AccessNet, CompatLevel, Compatible, Ruleset,
        RulesetAttr, RulesetCreated, RulesetCreatedAttr, ABI,
    };

    const RO_SYSTEM_DIRS: &[&str] = &[
        "/usr", "/bin", "/sbin", "/lib", "/lib64", "/etc", "/opt", "/proc",
    ];
    const RW_DEVICE_FILES: &[&str] = &[
        "/dev/null",
        "/dev/zero",
        "/dev/urandom",
        "/dev/random",
        "/dev/full",
    ];

    pub(super) fn probe_landlock() -> bool {
        Ruleset::default()
            .set_compatibility(CompatLevel::HardRequirement)
            .handle_access(AccessFs::from_all(ABI::V1))
            .and_then(|r| r.create())
            .is_ok()
    }

    fn build_ruleset(
        cfg: &SandboxConfig,
        cwd: Option<&Path>,
        executable: &str,
    ) -> std::result::Result<RulesetCreated, landlock::RulesetError> {
        // ABI::V3 covers full file/dir operations including Refer and Truncate
        // without unexpectedly blocking terminal ioctls on inherited ptys (V5).
        let fs_all = AccessFs::from_all(ABI::V3);
        let fs_read = AccessFs::from_read(ABI::V3);

        let mut ruleset = Ruleset::default()
            .set_compatibility(CompatLevel::BestEffort)
            .handle_access(fs_all)?;

        if cfg.deny_network {
            // BestEffort silently degrades on ABI < V4 (no net rules) and
            // restricts TCP (V4+) / UDP (V10+) when supported.
            ruleset = ruleset.handle_access(AccessNet::from_all(ABI::V10))?;
        }

        let mut created = ruleset.create()?;

        // Read-only system directories + executable path + configured extras.
        let mut ro_paths: Vec<PathBuf> = RO_SYSTEM_DIRS.iter().map(PathBuf::from).collect();
        if let Some(exe) = crate::find_executable(executable) {
            ro_paths.push(exe);
        } else {
            let p = PathBuf::from(executable);
            if p.exists() {
                ro_paths.push(p);
            }
        }
        ro_paths.extend(cfg.extra_ro_paths.iter().cloned());
        created = created.add_rules(path_beneath_rules(&ro_paths, fs_read))?;

        // Standard character devices needed by CLIs/runtimes (file-scoped).
        created = created.add_rules(path_beneath_rules(
            RW_DEVICE_FILES,
            AccessFs::ReadFile | AccessFs::WriteFile | AccessFs::Truncate,
        ))?;

        // Read-write workspace/cwd, optional temp dirs, and configured extras.
        let mut rw_paths: Vec<PathBuf> = Vec::new();
        if let Some(dir) = cwd {
            rw_paths.push(dir.to_path_buf());
        } else if let Ok(dir) = std::env::current_dir() {
            rw_paths.push(dir);
        }
        if cfg.allow_tmp {
            let tmp = PathBuf::from("/tmp");
            let env_tmp = std::env::temp_dir();
            rw_paths.push(tmp.clone());
            if env_tmp != tmp {
                rw_paths.push(env_tmp);
            }
        }
        rw_paths.extend(cfg.extra_rw_paths.iter().cloned());
        created = created.add_rules(path_beneath_rules(&rw_paths, fs_all))?;

        Ok(created)
    }

    pub(super) fn clamp_rlimit(desired: u64, current_max: libc::rlim_t) -> libc::rlim_t {
        if current_max == libc::RLIM_INFINITY {
            desired as libc::rlim_t
        } else {
            (desired as libc::rlim_t).min(current_max)
        }
    }

    /// Async-signal-safe `getrlimit` + clamped `setrlimit` (no alloc, no lock).
    fn set_rlimit(resource: libc::__rlimit_resource_t, desired: u64) -> std::io::Result<()> {
        let mut current = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `current` is valid writable memory; `getrlimit` is async-signal-safe.
        if unsafe { libc::getrlimit(resource, &mut current) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let target = clamp_rlimit(desired, current.rlim_max);
        let lim = libc::rlimit {
            rlim_cur: target,
            rlim_max: target,
        };
        // SAFETY: `lim` is initialized and `setrlimit` is async-signal-safe.
        if unsafe { libc::setrlimit(resource, &lim) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    pub(super) fn apply_linux_isolation(
        cmd: &mut tokio::process::Command,
        cfg: &SandboxConfig,
        cwd: Option<&Path>,
        executable: &str,
    ) -> bool {
        let mut landlock_ruleset = if super::landlock_supported() {
            match build_ruleset(cfg, cwd, executable) {
                Ok(rs) => Some(rs),
                Err(e) => {
                    tracing::warn!(
                        target: "a2all_harness::sandbox",
                        error = %e,
                        "failed to build Landlock ruleset; degrading without Landlock isolation"
                    );
                    None
                }
            }
        } else {
            tracing::warn!(
                target: "a2all_harness::sandbox",
                "sandbox requested but Linux Landlock is unsupported on this kernel; degrading without filesystem/network isolation"
            );
            None
        };

        let enforced = landlock_ruleset.is_some();
        let limits = cfg.rlimits.clone();

        // SAFETY: the closure runs between `fork` and `exec` in the child and
        // performs only async-signal-safe syscalls (`getrlimit`, `setrlimit`,
        // `prctl`, `landlock_restrict_self`, `close`), with no allocations,
        // locks, or logging.
        unsafe {
            cmd.pre_exec(move || {
                if let Some(cpu) = limits.cpu_secs {
                    set_rlimit(libc::RLIMIT_CPU, cpu)?;
                }
                if let Some(nofile) = limits.nofile {
                    set_rlimit(libc::RLIMIT_NOFILE, nofile)?;
                }
                if let Some(mem) = limits.address_space_bytes {
                    set_rlimit(libc::RLIMIT_AS, mem)?;
                }
                if let Some(ruleset) = landlock_ruleset.take() {
                    ruleset
                        .restrict_self()
                        .map_err(|_| std::io::Error::from_raw_os_error(libc::EPERM))?;
                }
                Ok(())
            });
        }

        enforced
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_env_value_parses_flags() {
        assert!(!SandboxConfig::from_env_value(None).enabled);
        assert!(!SandboxConfig::from_env_value(Some("")).enabled);
        assert!(!SandboxConfig::from_env_value(Some("0")).enabled);
        assert!(!SandboxConfig::from_env_value(Some("false")).enabled);
        assert!(!SandboxConfig::from_env_value(Some("no")).enabled);
        assert!(SandboxConfig::from_env_value(Some("1")).enabled);
        assert!(SandboxConfig::from_env_value(Some("true")).enabled);
        assert!(SandboxConfig::from_env_value(Some(" TRUE ")).enabled);
        assert!(SandboxConfig::from_env_value(Some("yes")).enabled);
    }

    #[test]
    fn secret_env_names_are_detected() {
        for secret in [
            "OPENAI_API_KEY",
            "ANTHROPIC_API_KEY",
            "GITHUB_TOKEN",
            "GH_TOKEN",
            "MY_SECRET",
            "db_password",
            "SERVICE_PASSWD",
            "GOOGLE_CREDENTIAL",
            "AWS_CREDENTIALS",
            "TOKEN",
            "KEY",
            "SECRET",
        ] {
            assert!(is_secret_env_name(secret), "expected secret: {secret}");
        }
        for safe in ["PATH", "HOME", "LANG", "TERM", "CUSTOM_FLAG", "TOKENS_USED"] {
            assert!(!is_secret_env_name(safe), "expected safe: {safe}");
        }
    }

    #[test]
    fn scrub_env_keeps_allowlist_and_never_inherits_secrets() {
        let cfg = SandboxConfig {
            enabled: true,
            env_allowlist: vec!["CUSTOM_SAFE".into(), "OPENAI_API_KEY".into()],
            ..SandboxConfig::default()
        };
        let parent = vec![
            ("PATH", "/usr/bin"),
            ("HOME", "/home/u"),
            ("LANG", "C.UTF-8"),
            ("CUSTOM_SAFE", "ok"),
            ("UNLISTED", "drop"),
            ("OPENAI_API_KEY", "sk-leak"),
            ("MY_TOKEN", "tok-leak"),
            ("APP_SECRET", "sec-leak"),
            ("DB_PASSWORD", "pw-leak"),
        ]
        .into_iter()
        .map(|(k, v)| (OsString::from(k), OsString::from(v)));

        let kept: Vec<(String, String)> = scrub_env_vars(parent, &cfg)
            .into_iter()
            .map(|(k, v)| (k.into_string().unwrap(), v.into_string().unwrap()))
            .collect();

        assert_eq!(
            kept,
            vec![
                ("PATH".into(), "/usr/bin".into()),
                ("HOME".into(), "/home/u".into()),
                ("LANG".into(), "C.UTF-8".into()),
                ("CUSTOM_SAFE".into(), "ok".into()),
            ]
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn clamp_rlimit_respects_hard_limit() {
        assert_eq!(linux::clamp_rlimit(4096, 1024), 1024);
        assert_eq!(linux::clamp_rlimit(512, 1024), 512);
        assert_eq!(linux::clamp_rlimit(4096, libc::RLIM_INFINITY), 4096);
    }
}
