// SPDX-License-Identifier: MIT OR Apache-2.0
//! The forward rides on `net-mesh-sdk` only. Reaching the core is the SDK's job,
//! and `rtc-bootstrap` would pull in the whole WebRTC stack to get an HTTP server.

const MANIFEST: &str = include_str!("../Cargo.toml");

#[test]
fn the_forward_depends_on_the_sdk_and_never_on_the_core() {
    let manifest: toml::Value = toml::from_str(MANIFEST).expect("parse Cargo.toml");
    let deps = manifest["dependencies"].as_table().expect("dependencies");
    let sdk = deps.get("net-mesh-sdk").expect("the SDK");
    for (name, spec) in deps {
        let package = spec.get("package").and_then(toml::Value::as_str);
        for name in [Some(name.as_str()), package].into_iter().flatten() {
            assert!(
                !["net", "net-mesh"].contains(&name),
                "direct dependency on the core: {name}"
            );
        }
    }
    let features = sdk["features"].as_array().expect("features");
    for feature in features.iter().filter_map(toml::Value::as_str) {
        assert!(
            !["webrtc", "rtc-bootstrap", "full"].contains(&feature),
            "{feature}"
        );
    }
}
