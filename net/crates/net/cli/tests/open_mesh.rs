//! An open mesh through the CLI: anybody joins it with a public descriptor.
//! Real subprocesses on loopback.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use serde_json::Value;

struct Fx {
    tmp: tempfile::TempDir,
}

impl Fx {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = tmp.path().join("config.toml");
        std::fs::write(&cfg, "").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&cfg, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        Self { tmp }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.tmp.path().join(name)
    }

    fn arg(&self, name: &str) -> String {
        self.path(name).display().to_string()
    }

    fn command(&self) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_net-mesh"));
        c.env_remove("NET_MESH_CONFIG")
            .env_remove("NET_MESH_PROFILE")
            .args(["--output", "json", "--config"])
            .arg(self.path("config.toml"))
            .stdin(Stdio::null());
        c
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command().args(args).output().unwrap()
    }

    fn json(&self, args: &[&str]) -> Value {
        let out = self.run(args);
        assert!(out.status.success(), "{args:?}: {}", stderr(&out));
        serde_json::from_slice(&out.stdout).unwrap()
    }

    fn refused(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(!out.status.success(), "{args:?} was accepted");
        stderr(&out)
    }

    /// A mesh root key; returns its file.
    fn root(&self, name: &str) -> String {
        let file = self.arg(name);
        self.json(&["identity", "generate", "--out", &file]);
        file
    }

    fn hub_contact(&self, state: &str, addr: &str) -> String {
        let state = self.arg(state);
        let out = self.json(&["mesh", "hub-contact", "--addr", addr, "--state-dir", &state]);
        out["hub"].as_str().unwrap().to_string()
    }
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn text(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap().trim().to_string()
}

#[test]
fn a_descriptor_is_signed_inspected_and_replaced() {
    let fx = Fx::new();
    let root = fx.root("root.toml");
    let hub = fx.hub_contact("hub", "hub.example.net:7777");
    // The hub keeps its keys: the contact can be asked for again.
    assert_eq!(hub, fx.hub_contact("hub", "hub.example.net:7777"));

    let (first, second) = (fx.arg("one"), fx.arg("two"));
    let made = fx.json(&[
        "mesh",
        "descriptor",
        "sign",
        "--root-identity",
        &root,
        "--name",
        "street",
        "--hub",
        &hub,
        "--out",
        &first,
    ]);
    assert_eq!(made["serial"], 1);
    assert_eq!(made["hubs"], serde_json::json!([hub]));
    let root_hex = made["root"].as_str().unwrap();

    // From the file, and from the text itself.
    for source in [first.clone(), text(&fx.path("one"))] {
        let seen = fx.json(&["mesh", "descriptor", "inspect", &source, "--root", root_hex]);
        assert_eq!(seen["name"], "street");
        assert_eq!(seen["trust_domain"], made["trust_domain"]);
    }
    let foreign = "11".repeat(32);
    let why = fx.refused(&["mesh", "descriptor", "inspect", &first, "--root", &foreign]);
    assert!(why.contains("pinned root"), "{why}");

    // The next one keeps the mesh key unless told otherwise.
    let sign_next = |root: &str, out: &str, extra: &[&str]| {
        let mut args = vec![
            "mesh",
            "descriptor",
            "sign",
            "--root-identity",
            root,
            "--previous",
            &first,
            "--hub",
            &hub,
            "--out",
            out,
        ];
        args.extend(extra);
        fx.run(&args)
    };
    assert!(sign_next(&root, &second, &[]).status.success());
    let next = fx.json(&["mesh", "descriptor", "inspect", &second]);
    assert_eq!((&next["serial"], &next["name"]), (&2.into(), &made["name"]));
    assert_eq!(next["trust_domain"], made["trust_domain"]);

    let moved = fx.arg("moved");
    assert!(sign_next(&root, &moved, &["--new-key"]).status.success());
    let moved = fx.json(&["mesh", "descriptor", "inspect", &moved]);
    assert_ne!(moved["trust_domain"], made["trust_domain"]);

    // Another root cannot continue this mesh, and no file is replaced.
    let other = fx.root("other.toml");
    let out = sign_next(&other, &fx.arg("three"), &[]);
    assert!(!out.status.success() && !fx.path("three").exists());
    assert!(!sign_next(&root, &second, &[]).status.success());
}
