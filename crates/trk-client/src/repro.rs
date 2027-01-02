//! Automatic reproducibility capture on `RunHandle::open()`: git SHA, dirty status, dirty file
//! list, secret-redacted size-capped `git diff`, redacted CLI args, hostname, and SLURM/K8s env.

use serde_json::{Map, Value, json};
use std::{path::Path, process::Command};
use trk_core::{GIT_DIFF, GIT_DIRTY_FILES, redact};

/// Maximum bytes retained from `git diff HEAD` (256 KiB) after redaction.
pub const MAX_GIT_DIFF_BYTES: usize = 256 << 10;
/// Maximum dirty file paths captured from `git status --porcelain`.
const MAX_DIRTY_FILES: usize = 256;

const ENV_ALLOWLIST: &[&str] = &[
    "SLURM_JOB_ID",
    "SLURM_JOB_NAME",
    "SLURM_NODEID",
    "SLURM_PROCID",
    "SLURM_LOCALID",
    "SLURM_NTASKS",
    "SLURM_NODELIST",
    "SLURM_CLUSTER_NAME",
    "SLURM_PARTITION",
    "KUBERNETES_SERVICE_HOST",
    "POD_NAME",
    "POD_NAMESPACE",
    "NODE_NAME",
    "RANK",
    "LOCAL_RANK",
    "WORLD_SIZE",
    "MASTER_ADDR",
    "MASTER_PORT",
    "CUDA_VISIBLE_DEVICES",
];

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReproSnapshot {
    pub git_sha: Option<String>,
    pub git_dirty: bool,
    pub git_dirty_files: Vec<String>,
    pub git_diff: Option<String>,
    pub command: Option<String>,
    pub host_meta: Value,
}

/// Captures git state, CLI command line, hostname, and SLURM/K8s environment from the current process.
pub fn capture_repro() -> ReproSnapshot {
    let cwd = std::env::current_dir().ok();
    let args: Vec<String> = std::env::args().collect();
    let env: Vec<(String, String)> = std::env::vars().collect();
    capture_repro_in(cwd.as_deref(), &args, &env)
}

/// Pure, testable capture against an explicit working directory, argument slice, and env list.
pub fn capture_repro_in(dir: Option<&Path>, args: &[String], env: &[(String, String)]) -> ReproSnapshot {
    let mut snap = ReproSnapshot::default();
    let mut meta = Map::new();

    if !args.is_empty() {
        let joined = args.join(" ");
        snap.command = Some(redact::text(&joined));
    }

    if let Some(dir) = dir {
        if let Some(sha) = run_git(dir, &["rev-parse", "HEAD"]) {
            let sha = sha.trim().to_owned();
            if !sha.is_empty() {
                snap.git_sha = Some(sha);
            }
        }
        if let Some(porcelain) = run_git(dir, &["status", "--porcelain"]) {
            let files: Vec<String> = porcelain
                .lines()
                .filter_map(|l| {
                    let rest = l.get(3..)?.trim();
                    (!rest.is_empty()).then(|| rest.to_owned())
                })
                .take(MAX_DIRTY_FILES)
                .collect();
            if !files.is_empty() {
                snap.git_dirty = true;
                meta.insert(GIT_DIRTY_FILES.into(), json!(files));
                snap.git_dirty_files = files;
            }
        }
        if snap.git_dirty
            && let Some(raw_diff) = run_git(dir, &["diff", "HEAD"])
            && !raw_diff.trim().is_empty()
        {
            let truncated = truncate_utf8(&raw_diff, MAX_GIT_DIFF_BYTES);
            let clean = redact::text(&truncated);
            meta.insert(GIT_DIFF.into(), Value::String(clean.clone()));
            snap.git_diff = Some(clean);
        }
    }

    if let Some(host) = detect_hostname(env) {
        meta.insert("hostname".into(), Value::String(host));
    }
    let mut slurm = Map::new();
    let mut k8s = Map::new();
    let mut dist = Map::new();
    for (k, v) in env {
        if !ENV_ALLOWLIST.contains(&k.as_str()) || v.is_empty() {
            continue;
        }
        let clean_val = Value::String(redact::text(v));
        if k.starts_with("SLURM_") {
            slurm.insert(k.clone(), clean_val);
        } else if k.starts_with("KUBERNETES_") || k.starts_with("POD_") || k == "NODE_NAME" {
            k8s.insert(k.clone(), clean_val);
        } else {
            dist.insert(k.clone(), clean_val);
        }
    }
    if !slurm.is_empty() {
        meta.insert("slurm".into(), Value::Object(slurm));
    }
    if !k8s.is_empty() {
        meta.insert("kubernetes".into(), Value::Object(k8s));
    }
    if !dist.is_empty() {
        meta.insert("distributed".into(), Value::Object(dist));
    }

    let mut host_meta = Value::Object(meta);
    redact::json(&mut host_meta);
    snap.host_meta = host_meta;
    snap
}

fn run_git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git").current_dir(dir).env("GIT_OPTIONAL_LOCKS", "0").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn detect_hostname(env: &[(String, String)]) -> Option<String> {
    if let Some((_, h)) = env.iter().find(|(k, v)| k == "HOSTNAME" && !v.is_empty()) {
        return Some(h.clone());
    }
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        // SAFETY: `buf` is valid writable memory of length `buf.len()`.
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
        if rc == 0 {
            let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            if end > 0 {
                return Some(String::from_utf8_lossy(&buf[..end]).into_owned());
            }
        }
    }
    None
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n... [truncated]", &s[..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn captures_git_diff_redacts_secrets_and_collects_slurm_k8s_env() {
        let dir = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let st = Command::new("git")
                .current_dir(dir.path())
                .args(args)
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@example.com")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@example.com")
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        git(&["init", "-q"]);
        std::fs::write(dir.path().join("train.py"), "lr = 3e-4\n").unwrap();
        git(&["add", "train.py"]);
        git(&["commit", "-q", "-m", "init"]);

        // Introduce a dirty diff containing a secret credential.
        std::fs::write(dir.path().join("train.py"), "lr = 2e-4\nHF_TOKEN=hf_abcdefghijklmnopqrstuvwxyz123456\n")
            .unwrap();

        let args = vec![
            "python".into(),
            "train.py".into(),
            "--api-key".into(),
            "supersecret123".into(),
            "--lr".into(),
            "2e-4".into(),
        ];
        let env = vec![
            ("SLURM_JOB_ID".into(), "98765".into()),
            ("POD_NAME".into(), "trainer-0".into()),
            ("RANK".into(), "3".into()),
            ("AWS_SECRET_ACCESS_KEY".into(), "should-not-appear".into()),
        ];

        let snap = capture_repro_in(Some(dir.path()), &args, &env);
        assert!(snap.git_sha.as_deref().is_some_and(|s| s.len() == 40));
        assert!(snap.git_dirty);
        assert_eq!(snap.git_dirty_files, vec!["train.py"]);

        let diff = snap.git_diff.as_deref().unwrap();
        assert!(diff.contains("lr = 2e-4"), "{diff}");
        assert!(!diff.contains("hf_abcdef"), "secret leaked into git diff: {diff}");
        assert!(diff.contains(redact::MASK), "{diff}");

        let cmd = snap.command.as_deref().unwrap();
        assert!(!cmd.contains("supersecret123"), "secret leaked into command: {cmd}");
        assert!(cmd.contains("--lr 2e-4"), "{cmd}");

        assert_eq!(snap.host_meta["slurm"]["SLURM_JOB_ID"], "98765");
        assert_eq!(snap.host_meta["kubernetes"]["POD_NAME"], "trainer-0");
        assert_eq!(snap.host_meta["distributed"]["RANK"], "3");
        assert!(!snap.host_meta.to_string().contains("should-not-appear"));
    }
}
