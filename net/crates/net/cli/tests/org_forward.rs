// SPDX-License-Identifier: MIT OR Apache-2.0
//! `net-mesh org sign-forward-roster` and what of `org kill-forward` needs no
//! running node. That a kill ends every identity at the nodes that apply it is
//! shown in `adapters/serverless/tests/breaker.rs`.

use assert_cmd::prelude::*;
use net_sdk::org::roster::ForwardRoster;
use std::path::Path;
use std::process::Command;

fn net() -> Command {
    Command::cargo_bin("net-mesh").unwrap()
}

fn sign(dir: &Path, extra: &[&str]) -> Command {
    sign_as(dir, "1", extra)
}

fn sign_as(dir: &Path, serial: &str, extra: &[&str]) -> Command {
    let key = dir.join("org.toml");
    if !key.exists() {
        net()
            .args(["org", "keygen", "--out"])
            .arg(&key)
            .assert()
            .code(0);
    }
    let mut command = net();
    command
        .args([
            "org",
            "sign-forward-roster",
            "--serial",
            serial,
            "--forward",
        ])
        .arg("11".repeat(32))
        .arg("--org-key")
        .arg(&key)
        .arg("--out")
        .arg(dir.join("roster.json"))
        .arg("--kill-out")
        .arg(dir.join("kill.json"))
        .args(extra);
    command
}

#[test]
fn a_roster_and_its_kill_bundle_are_written_together() {
    let dir = tempfile::tempdir().unwrap();
    let (orders, shared) = (
        format!("orders={}@4", "01".repeat(32)),
        format!("shared={}@1", "02".repeat(32)),
    );
    sign(dir.path(), &["--deployment", &orders, "--shared", &shared])
        .assert()
        .code(0);
    let text = std::fs::read_to_string(dir.path().join("roster.json")).unwrap();
    let roster: ForwardRoster = serde_json::from_str(&text).unwrap();
    roster.verify().unwrap();
    assert_eq!(roster.max_certificate_seconds(), 30 * 86_400);

    let out = net()
        .args([
            "--output",
            "json",
            "org",
            "kill-forward",
            "--dry-run",
            "--verifier",
            "self",
        ])
        .arg("--bundle")
        .arg(dir.path().join("kill.json"))
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let shown: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(shown["floors"][0]["minimum_generation"], 5);
    assert_eq!(shown["floors"][1]["minimum_generation"], 2);

    // Neither is overwritten, and nobody is told to force it.
    let files = ["roster.json", "kill.json"].map(|f| dir.path().join(f));
    let before = files.clone().map(|f| std::fs::read(f).unwrap());
    let out = sign(dir.path(), &["--deployment", &orders])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let why = String::from_utf8_lossy(&out.stderr);
    assert!(
        why.contains("is there already") && !why.contains("--force"),
        "{why}"
    );
    assert_eq!(files.map(|f| std::fs::read(f).unwrap()), before);
}

#[test]
fn a_later_roster_keeps_the_end_of_those_who_left() {
    let dir = tempfile::tempdir().unwrap();
    let (old, new) = (
        format!("old={}@4", "01".repeat(32)),
        format!("new={}@1", "02".repeat(32)),
    );
    sign(dir.path(), &["--deployment", &old]).assert().code(0);
    let path = |name: &str| dir.path().join(name);
    for (from, to) in [
        ("roster.json", "roster-1.json"),
        ("kill.json", "kill-1.json"),
    ] {
        std::fs::rename(path(from), path(to)).unwrap();
    }
    let kill = |bundle: &str, roster: &str| {
        net()
            .args([
                "org",
                "kill-forward",
                "--dry-run",
                "--verifier",
                "self",
                "--bundle",
            ])
            .arg(path(bundle))
            .arg("--roster")
            .arg(path(roster))
            .output()
            .unwrap()
    };
    let next = |extra: &[&str]| {
        for name in ["roster.json", "kill.json"] {
            let _ = std::fs::remove_file(path(name));
        }
        let out = sign_as(dir.path(), "2", &[&["--deployment", &new], extra].concat())
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    // Whoever forgets the last bundle is told.
    assert!(next(&[]).contains("no --previous-kill"));
    assert!(kill("kill.json", "roster.json").status.success());
    let out = kill("kill.json", "roster-1.json");
    let why = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && why.contains("does not revoke old"),
        "{why}"
    );
    let previous = path("kill-1.json");
    let said = next(&["--previous-kill", previous.to_str().unwrap()]);
    assert!(!said.contains("note:"), "{said}");
    for roster in ["roster.json", "roster-1.json"] {
        assert!(kill("kill.json", roster).status.success(), "{roster}");
    }
}

#[test]
fn a_roster_that_could_not_be_enforced_is_not_signed() {
    let dir = tempfile::tempdir().unwrap();
    let one = format!("orders={}@1", "01".repeat(32));
    let bad: [&[&str]; 7] = [
        &[],
        &["--deployment", &one, "--deployment", &one],
        &["--deployment", "orders"],
        &["--deployment", &one, "--max-certificate", "soon"],
        &["--deployment", &one, "--max-certificate", "0s"],
        &["--deployment", &one, "--max-certificate", "500ms"],
        &["--deployment", &one, "--max-certificate", "1500ms"],
    ];
    for extra in bad {
        sign(dir.path(), extra).assert().failure();
        assert!(!dir.path().join("roster.json").exists() && !dir.path().join("kill.json").exists());
    }
}

#[test]
fn a_changed_kill_bundle_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let one = format!("orders={}@1", "01".repeat(32));
    sign(dir.path(), &["--deployment", &one]).assert().code(0);
    let path = dir.path().join("kill.json");
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, text.replace(&"01".repeat(32), &"03".repeat(32))).unwrap();
    net()
        .args([
            "org",
            "kill-forward",
            "--dry-run",
            "--verifier",
            "self",
            "--bundle",
        ])
        .arg(&path)
        .assert()
        .failure();
}
