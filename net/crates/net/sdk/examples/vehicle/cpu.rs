//! A share of a processor core for each node of a fleet, as the computers of a
//! car are slower than this one. Linux only, by control groups, and it takes the
//! right to mount them: see `linux.sh`.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use super::topology::Error;

/// A node that has used its share waits for the next period. The kernel's usual
/// 100 ms would hide everything else that is measured here.
const PERIOD_US: u32 = 10_000;

/// Give `process` this many percent of one core, over all its threads.
pub fn limit(process: u32, percent: u32) -> Result<(), Error> {
    static ROOT: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    let root = ROOT.get_or_init(|| mount().map_err(|error| error.to_string()));
    let root = root.as_ref().map_err(|error| error.as_str())?;
    let own = root.join(process.to_string());
    std::fs::create_dir(&own)?;
    let quota = PERIOD_US * percent / 100;
    std::fs::write(own.join("cpu.max"), format!("{quota} {PERIOD_US}"))?;
    Ok(std::fs::write(
        own.join("cgroup.procs"),
        process.to_string(),
    )?)
}

fn mount() -> Result<PathBuf, Error> {
    let root = std::env::temp_dir().join(format!("car-{}-cpu", std::process::id()));
    std::fs::create_dir_all(&root)?;
    let mounted = Command::new("mount")
        .args(["-t", "cgroup2", "none"])
        .arg(&root)
        .status()?;
    if !mounted.success() {
        return Err("no right to mount control groups".into());
    }
    // Only a group without processes of its own can share out.
    let rest = root.join("rest");
    std::fs::create_dir_all(&rest)?;
    for process in read(&root.join("cgroup.procs"))?.lines() {
        // It may have ended since.
        let _ = std::fs::write(rest.join("cgroup.procs"), process);
    }
    std::fs::write(root.join("cgroup.subtree_control"), "+cpu")?;
    Ok(root)
}

fn read(path: &Path) -> Result<String, Error> {
    Ok(std::fs::read_to_string(path)?)
}
