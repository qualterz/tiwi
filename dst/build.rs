//! Build script: bakes the git commit into the binary as the DST_COMMIT env var.
//!
//! The value comes from `git rev-parse HEAD` and is recorded in the trace's commit column;
//! it stays unset when git or a repo is unavailable, leaving that column null.

use std::path::PathBuf;
use std::process::Command;

fn main() {
    emit_git_rerun_hints();

    // Baked at compile time so the binary carries the commit it was built from, regardless of the
    // directory it is later run in. Stays unset when git or a repo is unavailable (source tarball,
    // CI export), which leaves the trace column null rather than failing the build.
    if let Some(commit) = git_stdout(&["rev-parse", "HEAD"]) {
        println!("cargo:rustc-env=DST_COMMIT={commit}");
    }
}

fn emit_git_rerun_hints() {
    if let Some(head_path) = git_path("HEAD")
        && head_path.exists()
    {
        println!("cargo:rerun-if-changed={}", head_path.display());
    }
    if let Some(sym_ref) = git_stdout(&["symbolic-ref", "-q", "HEAD"])
        && let Some(ref_path) = git_path(&sym_ref)
        && ref_path.exists()
    {
        println!("cargo:rerun-if-changed={}", ref_path.display());
    }
    if let Some(packed_refs) = git_path("packed-refs")
        && packed_refs.exists()
    {
        println!("cargo:rerun-if-changed={}", packed_refs.display());
    }
}

fn git_path(rel: &str) -> Option<PathBuf> {
    git_stdout(&["rev-parse", "--git-path", rel]).map(PathBuf::from)
}

fn git_stdout(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8(out.stdout).ok()?.trim().to_owned();
    (!text.is_empty()).then_some(text)
}
