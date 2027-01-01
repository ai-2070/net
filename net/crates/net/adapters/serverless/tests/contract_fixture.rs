// SPDX-License-Identifier: MIT OR Apache-2.0
//! `fixtures/contract_v1.json` holds this crate and `sdk-serverless` to the same
//! bytes. It is written from here (`UPDATE_FIXTURES=1`) and read by both. Each
//! side refuses the bad messages of the kinds that it receives.

use ed25519_dalek::SigningKey;
use net_serverless::contract::{self, Code, Delivery, Invoke, SignedRequest, MAX_AGE_MS};
use net_serverless::gate::{Gate, Headers};
use net_serverless::ledger::{token_id, Ledger};
use net_serverless::scope::ScopeDoc;
use serde_json::{json, Value};

const PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/contract_v1.json"
);
const NOW: u64 = 1_798_761_600_000;
const STARTED: u64 = NOW - 60_000;
const LABEL: &str = "orders";

fn forward() -> SigningKey {
    SigningKey::from_bytes(&[0x11; 32])
}
fn workload() -> SigningKey {
    SigningKey::from_bytes(&[0x22; 32])
}
fn public(key: &SigningKey) -> [u8; 32] {
    key.verifying_key().to_bytes()
}

const INVOKE: &str = concat!(
    r#"{"contract":1,"call_shape":"unary","organization":"abababababababababababababababababababababababababababababababab","#,
    r#""capability":"orders.read","deadline_ms":5000,"payload_b64":"eyJpZCI6N30="}"#
);

/// A request as it goes over HTTP.
struct Sent {
    name: &'static str,
    signer: SigningKey,
    forward: [u8; 32],
    path: &'static str,
    timestamp: u64,
    nonce: [u8; 16],
    body: String,
}

fn sent(name: &'static str) -> Sent {
    Sent {
        name,
        signer: workload(),
        forward: public(&forward()),
        path: "/v1/invoke",
        timestamp: NOW,
        nonce: [0x33; 16],
        body: INVOKE.into(),
    }
}

impl Sent {
    fn json(&self) -> Value {
        let signed = SignedRequest {
            forward: &self.forward,
            deployment: LABEL,
            method: "POST",
            path: self.path,
            timestamp: self.timestamp,
            nonce: &self.nonce,
            body: self.body.as_bytes(),
        };
        let transcript = signed.transcript();
        json!({
            "name": self.name, "method": "POST", "path": self.path, "now": NOW,
            "headers": {
                "x-net-forward": hex::encode(self.forward),
                "x-net-nonce": hex::encode(self.nonce),
                "x-net-deployment": LABEL,
                "x-net-timestamp": self.timestamp.to_string(),
                "x-net-signature": contract::sign(&self.signer, &transcript),
            },
            "body": self.body,
            "transcript": hex::encode(transcript),
        })
    }
}

/// `edit` what was sent, after it was signed, and say how it is refused.
fn refused(sent: Sent, code: Code, edit: impl FnOnce(&mut Value)) -> Value {
    let mut value = sent.json();
    edit(&mut value);
    value.as_object_mut().unwrap().remove("transcript");
    value["code"] = json!(code);
    value
}

fn nothing(_: &mut Value) {}

fn invoke_with(edit: impl FnOnce(&mut Value)) -> String {
    let mut doc = serde_json::from_str(INVOKE).unwrap();
    edit(&mut doc);
    doc.to_string()
}

fn refused_requests() -> Vec<Value> {
    use Code::*;
    let body = |name, body: String| Sent { body, ..sent(name) };
    let without = |field: &'static str| {
        invoke_with(|d| {
            d.as_object_mut().unwrap().remove(field);
        })
    };
    let header = |name: &'static str, value: &'static str| {
        move |v: &mut Value| v["headers"][name] = value.into()
    };
    vec![
        refused(
            body("shape missing", without("call_shape")),
            UnsupportedCallShape,
            nothing,
        ),
        refused(
            body(
                "shape unknown",
                invoke_with(|d| d["call_shape"] = "server_stream".into()),
            ),
            UnsupportedCallShape,
            nothing,
        ),
        refused(sent("shape changed after signing"), Unauthenticated, |v| {
            v["body"] = INVOKE.replace("unary", "server_stream").into();
        }),
        refused(
            body("field unknown", invoke_with(|d| d["x"] = 1.into())),
            Malformed,
            nothing,
        ),
        refused(
            body(
                "field twice",
                INVOKE.replace("\"contract\":1,", "\"contract\":1,\"deadline_ms\":1,"),
            ),
            Malformed,
            nothing,
        ),
        refused(
            body("field missing", without("capability")),
            Malformed,
            nothing,
        ),
        refused(
            body(
                "contract unknown",
                invoke_with(|d| d["contract"] = 2.into()),
            ),
            UnsupportedContract,
            nothing,
        ),
        refused(
            body("organization in upper case", INVOKE.replace("abab", "ABAB")),
            Malformed,
            nothing,
        ),
        refused(
            body("base64 without padding", INVOKE.replace("N30=", "N30")),
            Malformed,
            nothing,
        ),
        refused(
            Sent {
                signer: forward(),
                ..sent("signed by another key")
            },
            Unauthenticated,
            nothing,
        ),
        refused(sent("another path"), Unauthenticated, |v| {
            v["path"] = "/v1/query".into()
        }),
        refused(sent("another method"), Unauthenticated, |v| {
            v["method"] = "PUT".into()
        }),
        refused(
            sent("another deployment"),
            Unauthenticated,
            header("x-net-deployment", "billing"),
        ),
        refused(
            Sent {
                forward: [0x44; 32],
                ..sent("for another forward")
            },
            WrongForward,
            nothing,
        ),
        refused(sent("signed for another forward"), Unauthenticated, {
            let other = Sent {
                forward: [0x44; 32],
                ..sent("")
            }
            .json();
            move |v| v["headers"]["x-net-signature"] = other["headers"]["x-net-signature"].clone()
        }),
        refused(sent("another body"), Unauthenticated, |v| {
            v["body"] = format!("{INVOKE} ").into()
        }),
        refused(
            sent("another time"),
            Unauthenticated,
            header("x-net-timestamp", "1798761600001"),
        ),
        refused(
            sent("another nonce"),
            Unauthenticated,
            header("x-net-nonce", "00000000000000000000000000000000"),
        ),
        refused(
            sent("a time with a sign"),
            Malformed,
            header("x-net-timestamp", "+1798761600000"),
        ),
        refused(
            Sent {
                timestamp: NOW - MAX_AGE_MS - 1_000,
                ..sent("31 seconds old")
            },
            StaleRequest,
            nothing,
        ),
        refused(
            Sent {
                timestamp: NOW + 6_000,
                ..sent("6 seconds ahead")
            },
            StaleRequest,
            nothing,
        ),
        refused(
            Sent {
                timestamp: STARTED + 5_000,
                ..sent("from before the restart line")
            },
            Restarting,
            |v| v["now"] = (STARTED + 6_000).into(),
        ),
        refused(
            sent("signed and with a token"),
            Unauthenticated,
            header("authorization", "Bearer x"),
        ),
        refused(sent("unsigned"), Unauthenticated, |v| {
            v["headers"]
                .as_object_mut()
                .unwrap()
                .remove("x-net-signature");
        }),
    ]
}

fn delivery() -> Delivery {
    Delivery {
        contract: 1,
        call_shape: "unary".into(),
        deployment: LABEL.into(),
        capability: "orders.read".into(),
        generation: 3,
        call_id: "55".repeat(16),
        deadline_at: NOW + 5_000,
        caller: contract::Caller {
            entity: "01".repeat(32),
            acting_org: "ab".repeat(32),
            provider_org: "ab".repeat(32),
            provider: "02".repeat(32),
        },
        payload_b64: contract::encode_payload(br#"{"id":7}"#),
    }
}

fn delivered(name: &str, label: &str, key: &SigningKey, timestamp: u64, body: String) -> Value {
    let (forward, nonce) = (public(&forward()), [0x66; 16]);
    let transcript =
        contract::delivery_transcript(&forward, label, timestamp, &nonce, body.as_bytes());
    json!({
        "name": name, "now": NOW,
        "headers": {
            "x-net-forward": hex::encode(forward),
            "x-net-nonce": hex::encode(nonce),
            "x-net-timestamp": timestamp.to_string(),
            "x-net-signature": contract::sign(key, &transcript),
        },
        "body": body,
        "transcript": hex::encode(transcript),
    })
}

fn refused_deliveries() -> Vec<Value> {
    use Code::*;
    let text = |d: &Delivery| serde_json::to_string(d).unwrap();
    let good = text(&delivery());
    let with = |name: &str, code: Code, edit: &dyn Fn(&mut Value)| {
        let mut doc: Value = serde_json::from_str(&good).unwrap();
        edit(&mut doc);
        (
            code,
            delivered(name, LABEL, &forward(), NOW, doc.to_string()),
        )
    };
    let mut caller_changed = delivered("caller changed", LABEL, &forward(), NOW, good.clone());
    caller_changed["body"] = good.replace(&"01".repeat(32), &"03".repeat(32)).into();
    let mut other_forward = delivered("another forward", LABEL, &forward(), NOW, good.clone());
    other_forward["headers"]["x-net-forward"] = "44".repeat(32).into();
    let twice = good.replace("\"generation\":3,", "\"generation\":3,\"generation\":3,");
    let list = vec![
        with("shape missing", UnsupportedCallShape, &|d| {
            d.as_object_mut().unwrap().remove("call_shape");
        }),
        with("shape unknown", UnsupportedCallShape, &|d| {
            d["call_shape"] = "duplex".into()
        }),
        with("contract unknown", UnsupportedContract, &|d| {
            d["contract"] = 2.into()
        }),
        with("field unknown", Malformed, &|d| d["x"] = 1.into()),
        with("caller's field unknown", Malformed, &|d| {
            d["caller"]["x"] = 1.into()
        }),
        (
            Malformed,
            delivered("field twice", LABEL, &forward(), NOW, twice),
        ),
        with("base64 without padding", Malformed, &|d| {
            d["payload_b64"] = "aGk".into()
        }),
        with("base64 with stray bits", Malformed, &|d| {
            d["payload_b64"] = "aGl=".into()
        }),
        with(
            "for another deployment, signed for this one",
            Malformed,
            &|d| {
                d["deployment"] = "billing".into();
            },
        ),
        with("capability without a handler", NotFound, &|d| {
            d["capability"] = "orders.drop".into()
        }),
        with("capability that every object has", NotFound, &|d| {
            d["capability"] = "constructor".into()
        }),
        with("deadline passed", DeadlineTooShort, &|d| {
            d["deadline_at"] = NOW.into()
        }),
        (Unauthenticated, caller_changed),
        (WrongForward, other_forward),
        (
            Unauthenticated,
            delivered(
                "another deployment's",
                "billing",
                &forward(),
                NOW,
                good.clone(),
            ),
        ),
        (
            Unauthenticated,
            delivered("another key's", LABEL, &workload(), NOW, good.clone()),
        ),
        (
            StaleRequest,
            delivered(
                "31 seconds old",
                LABEL,
                &forward(),
                NOW - 31_000,
                good.clone(),
            ),
        ),
        (
            StaleRequest,
            delivered(
                "6 seconds ahead",
                LABEL,
                &forward(),
                NOW + 6_000,
                good.clone(),
            ),
        ),
    ];
    list.into_iter()
        .map(|(code, mut value)| {
            value.as_object_mut().unwrap().remove("transcript");
            value["code"] = json!(code);
            value
        })
        .collect()
}

fn reply(name: &str, nonce: [u8; 16], status: u16, body: &str) -> Value {
    let transcript =
        contract::reply_transcript(&public(&forward()), &nonce, status, body.as_bytes());
    json!({
        "name": name, "nonce": hex::encode(nonce), "status": status, "body": body,
        "signature": contract::sign(&forward(), &transcript),
        "transcript": hex::encode(transcript),
    })
}

fn scopes() -> Vec<Value> {
    let parent = json!({
        "verbs": ["call", "offer", "delegate"],
        "targets": [{"organization": "ab".repeat(32), "capability": {"prefix": "orders."}}],
        "hosts": ["a.example.com"], "expires_at": NOW + 1_000,
        "calls_per_minute": 10, "max_active": 2,
    });
    let case = |name: &str, within: bool, edit: &dyn Fn(&mut Value)| {
        let mut child = parent.clone();
        edit(&mut child);
        json!({ "name": name, "parent": parent, "child": child, "within": within })
    };
    let capability = |c: Value| move |d: &mut Value| d["targets"][0]["capability"] = c.clone();
    vec![
        case("the same", true, &|_| {}),
        case(
            "exact inside a prefix",
            true,
            &capability(json!({"exact": "orders.read"})),
        ),
        case(
            "longer prefix",
            true,
            &capability(json!({"prefix": "orders.r"})),
        ),
        case("fewer hosts", true, &|d| d["hosts"] = json!([])),
        case("another verb", false, &|d| {
            d["verbs"] = json!(["call", "offer", "query"])
        }),
        case("another organization", false, &|d| {
            d["targets"][0]["organization"] = "cd".repeat(32).into();
        }),
        case(
            "shorter prefix",
            false,
            &capability(json!({"prefix": "orders"})),
        ),
        case(
            "another name",
            false,
            &capability(json!({"exact": "billing"})),
        ),
        case("another host", false, &|d| {
            d["hosts"] = json!(["b.example.com"])
        }),
        case("a later end", false, &|d| {
            d["expires_at"] = (NOW + 1_001).into()
        }),
        case("more in a minute", false, &|d| {
            d["calls_per_minute"] = 11.into()
        }),
        case("more at once", false, &|d| d["max_active"] = 3.into()),
    ]
}

fn build() -> Value {
    let token = format!(
        "nsb1.{}.{}",
        "ERERERERERERERERERERERERERERERERERERERERERE",
        "IiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiI"
    );
    let good = serde_json::to_string(&delivery()).unwrap();
    json!({
        "forward_seed": hex::encode(forward().to_bytes()),
        "forward_key": hex::encode(public(&forward())),
        "workload_seed": hex::encode(workload().to_bytes()),
        "workload_key": hex::encode(public(&workload())),
        "deployment": LABEL,
        "started": STARTED,
        "token": { "text": token, "id": token_id(&token).to_string() },
        "request": sent("an invocation").json(),
        "delivery": delivered("a delivery", LABEL, &forward(), NOW, good),
        "replies": [
            reply("ok", [0x33; 16], 200, r#"{"outcome":"ok","payload_b64":"aGk="}"#),
            reply("refused", [0x33; 16], 403, r#"{"outcome":"refused","code":"scope"}"#),
            reply("unknown", [0x33; 16], 504, r#"{"outcome":"unknown","reason":"timeout"}"#),
        ],
        "refused_requests": refused_requests(),
        "refused_deliveries": refused_deliveries(),
        "scopes": scopes(),
    })
}

fn fixture() -> Value {
    let text = std::fs::read_to_string(PATH).expect("the fixture");
    serde_json::from_str(&text).expect("JSON")
}

#[test]
fn the_fixture_is_what_this_crate_writes() {
    let built = build();
    if std::env::var_os("UPDATE_FIXTURES").is_some() {
        let text = serde_json::to_string_pretty(&built).unwrap() + "\n";
        std::fs::write(PATH, text).unwrap();
    }
    assert_eq!(
        fixture(),
        built,
        "run with UPDATE_FIXTURES=1 if this was meant"
    );
}

/// What the forward does with a request before it does what was asked.
fn receive(gate: &Gate, request: &Value) -> Result<(), Code> {
    let header = |name: &str| request["headers"][name].as_str();
    let headers = Headers {
        forward: header("x-net-forward"),
        nonce: header("x-net-nonce"),
        deployment: header("x-net-deployment"),
        timestamp: header("x-net-timestamp"),
        signature: header("x-net-signature"),
        authorization: header("authorization"),
    };
    let text = |name: &str| request[name].as_str().unwrap();
    let ledger = Ledger::new(public(&forward()), [0xab; 32]);
    let body = text("body").as_bytes();
    let now = request["now"].as_u64().unwrap();
    gate.check(&headers, text("method"), text("path"), body, &ledger, now)?;
    contract::parse::<Invoke>(body)?.check(contract::DEFAULT_PAYLOAD_BYTES)?;
    Ok(())
}

fn gate() -> Gate {
    let gate = Gate::new(public(&forward()), STARTED);
    gate.add(LABEL, public(&workload()));
    gate
}

#[test]
fn the_good_request_is_taken_once() {
    let (gate, fixture) = (gate(), fixture());
    assert_eq!(receive(&gate, &fixture["request"]), Ok(()));
    assert_eq!(receive(&gate, &fixture["request"]), Err(Code::Replayed));
}

#[test]
fn every_bad_request_is_refused_for_its_reason() {
    let fixture = fixture();
    let list = fixture["refused_requests"].as_array().unwrap();
    assert!(list.len() > 20);
    for request in list {
        let want: Code = serde_json::from_value(request["code"].clone()).unwrap();
        assert_eq!(receive(&gate(), request), Err(want), "{}", request["name"]);
    }
}

#[test]
fn a_child_is_inside_its_parent_or_refused() {
    for case in fixture()["scopes"].as_array().unwrap() {
        let scope = |name: &str| {
            let doc: ScopeDoc = serde_json::from_value(case[name].clone()).unwrap();
            doc.check().unwrap()
        };
        let within = scope("child").within(&scope("parent"));
        assert_eq!(Some(within), case["within"].as_bool(), "{}", case["name"]);
    }
}
