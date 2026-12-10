use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=../.git/HEAD");

    // Baked at compile time so the binary carries the commit it was built from, regardless of the
    // directory it is later run in. Stays unset when git or a repo is unavailable (source tarball,
    // CI export), which leaves the trace column null rather than failing the build.
    let commit = head_commit();
    if let Some(commit) = commit {
        println!("cargo:rustc-env=DST_COMMIT={commit}");
    }
}

fn head_commit() -> Option<String> {
    let out = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let commit = String::from_utf8(out.stdout).ok()?.trim().to_owned();
    (!commit.is_empty()).then_some(commit)
}
