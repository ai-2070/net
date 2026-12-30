//! Credential-status classification for a wrapped MCP server
//! (`MCP_BRIDGE_PLAN.md` Phase 1, `wrap/credentials.rs`).
//!
//! **Conservative by construction.** The plan's rule is load-bearing:
//! *detection failure must never become a permission bypass* — "unknown is
//! spicy until proven boring." So the only status that is *not* gated
//! ([`CredentialStatus::None`]) can be reached **only** through the explicit
//! forced downward override, never through detection. Everything the
//! classifier is unsure about lands on [`CredentialStatus::Unknown`], which
//! is treated exactly like `Credentialed` for consent.

// The status vocabulary graduated to the SDK (`net_sdk::consent`,
// `MCP_BRIDGE_SDK_PLAN.md` P0): the demand-side consent gate shares this
// exact enum, so wrap and serve can never drift on what counts as "spicy" —
// and its `from_wire` trust boundary (a wire `"none"` is never trusted) is
// documented with the implementation. What stays bridge-side is only the
// *classifier* below: it reasons over MCP server commands and env, which is
// MCP-specific. The status value it produces rides on the announcement as a
// `credential_status` metadata tag (see [`super::descriptor`]).
pub use net_sdk::consent::CredentialStatus;

/// Operator override of the detected status (the `net wrap` flags).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CredentialOverride {
    /// No override — use detection.
    #[default]
    Detect,
    /// `--credentialed`: force `Credentialed`. Upward (more restrictive),
    /// so always allowed.
    Credentialed,
    /// `--no-credentials`: force `None`. Downward (less restrictive), so it
    /// requires `--force` — otherwise it is rejected.
    NoCredentials,
}

impl CredentialOverride {
    /// Human-readable list of the accepted wire/CLI labels, for error
    /// messages. Kept next to [`Self::from_wire`] so the two never drift.
    pub const EXPECTED: &'static str = "detect | credentialed | no-credentials";

    /// The wire/CLI label for this override.
    pub fn as_str(self) -> &'static str {
        match self {
            CredentialOverride::Detect => "detect",
            CredentialOverride::Credentialed => "credentialed",
            CredentialOverride::NoCredentials => "no-credentials",
        }
    }

    /// Parse a wire/CLI override label; an unrecognised label returns `None`
    /// (the caller reports it, e.g. citing [`Self::EXPECTED`]). This is the
    /// one place the override vocabulary lives — the language bindings
    /// delegate here instead of each re-tabulating the match.
    pub fn from_wire(s: &str) -> Option<Self> {
        match s {
            "detect" => Some(CredentialOverride::Detect),
            "credentialed" => Some(CredentialOverride::Credentialed),
            "no-credentials" => Some(CredentialOverride::NoCredentials),
            _ => None,
        }
    }
}

/// The inputs the classifier reasons over: the wrapped command and the
/// environment additions passed to it.
#[derive(Debug, Clone, Copy)]
pub struct WrapEnv<'a> {
    /// The server program (`npx`, `uvx`, a path, …).
    pub program: &'a str,
    /// Its arguments (`-y`, `@modelcontextprotocol/server-github`, …).
    pub args: &'a [String],
    /// Environment additions passed to the wrapper — the place a wrapped
    /// tool's secrets are configured. Never transit the mesh.
    pub envs: &'a [(String, String)],
}

/// Why a classification was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClassifyError {
    /// `--no-credentials` lowers the status below what was detected; the
    /// plan requires `--force` to confirm the operator means it.
    #[error("--no-credentials lowers the credential status; pass --force to confirm")]
    DownwardOverrideRequiresForce,
    /// Strangers would get to use a credential.
    #[error("a public tool may not hold credentials, and this server has one: {0}")]
    PublicWithCredentials(String),
    /// Nobody said whether the server holds credentials.
    #[error(
        "a public tool may not hold credentials, and it is not known whether this server does; \
         if it has none, say so with --no-credentials --force"
    )]
    PublicWithUnknownCredentials,
}

/// Substrings that mark an environment variable **key** as secret-shaped.
/// Matched case-insensitively. Deliberately broad — a false positive only
/// over-gates (safe); a false negative could leak (unsafe).
const SECRET_KEY_MARKERS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "CREDENTIAL",
    "APIKEY",
    "API_KEY",
    "ACCESS_KEY",
    "PRIVATE_KEY",
    "AUTH",
    "BEARER",
    "SESSION",
    "COOKIE",
    // Bare "KEY" last so more specific markers report first if we ever
    // surface *which* marker matched.
    "KEY",
];

/// Substrings in the command / args that mark a **known external-API**
/// server. Extensible; the safety of the classifier does not depend on this
/// list being complete — anything unmatched falls to `Unknown`, which is
/// gated just the same.
const KNOWN_EXTERNAL_API_MARKERS: &[&str] = &[
    "server-github",
    "server-gitlab",
    "server-slack",
    "server-brave-search",
    "server-google-maps",
    "server-sentry",
    "server-linear",
    "server-notion",
];

/// Classify a wrapped server's credential status.
///
/// Order: an explicit override wins (upward freely, downward only with
/// `force`); otherwise detection runs and biases toward gated statuses.
pub fn classify(
    env: &WrapEnv,
    over: CredentialOverride,
    force: bool,
) -> Result<CredentialStatus, ClassifyError> {
    match over {
        // Upward override — more restrictive, always allowed.
        CredentialOverride::Credentialed => return Ok(CredentialStatus::Credentialed),
        // Downward override — the ONLY path to the ungated `None`, and only
        // with an explicit `--force`.
        CredentialOverride::NoCredentials => {
            return if force {
                Ok(CredentialStatus::None)
            } else {
                Err(ClassifyError::DownwardOverrideRequiresForce)
            };
        }
        CredentialOverride::Detect => {}
    }

    if secret_env(env.envs).is_some() {
        return Ok(CredentialStatus::Credentialed);
    }
    if is_known_external_api(env.program, env.args) {
        return Ok(CredentialStatus::ExternalApi);
    }
    // Unsure ⇒ spicy. Gated exactly like `Credentialed`.
    Ok(CredentialStatus::Unknown)
}

/// Whether an environment variable called `key` looks like it holds a secret.
fn is_secret_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    SECRET_KEY_MARKERS.iter().any(|m| upper.contains(m))
}

/// The first env-addition key that looks secret-shaped.
fn secret_env(envs: &[(String, String)]) -> Option<&str> {
    envs.iter()
        .map(|(k, _)| k.as_str())
        .find(|k| is_secret_key(k))
}

/// Whether the server may be opened to strangers.
///
/// `--no-credentials --force` settles what is not known. It does not outweigh
/// a credential in plain sight, which it does for a tool of the owner's own.
pub fn check_public(
    env: &WrapEnv,
    over: CredentialOverride,
    force: bool,
) -> Result<(), ClassifyError> {
    let seen = secret_env(env.envs)
        .map(|key| format!("--env {key}"))
        .or_else(|| {
            env.envs.iter().find_map(|(key, value)| {
                let seen = secret_value(value)?;
                Some(format!("--env {key} with {seen}"))
            })
        })
        .or_else(|| secret_arg(env.args))
        .or_else(|| {
            is_known_external_api(env.program, env.args)
                .then(|| "it is a client of an external service".to_string())
        });
    if let Some(seen) = seen {
        return Err(ClassifyError::PublicWithCredentials(seen));
    }
    match classify(env, over, force)? {
        CredentialStatus::None => Ok(()),
        CredentialStatus::Credentialed => Err(ClassifyError::PublicWithCredentials(
            "--credentialed says so".into(),
        )),
        _ => Err(ClassifyError::PublicWithUnknownCredentials),
    }
}

/// What the names of options, parameters and headers end with whose value is a
/// secret. `--max-tokens` is not one.
const SECRET_OPTION_ENDINGS: &[&str] = &[
    "token",
    "secret",
    "password",
    "passwd",
    "credentials",
    "bearer",
    "api-key",
    "apikey",
    "access-key",
    "private-key",
];

/// Headers that carry a credential, beside those named like a secret option.
const SECRET_HEADERS: &[&str] = &["authorization", "proxy-authorization", "cookie"];

/// Whether an option, a parameter or a header called `name` has a secret for its
/// value. One written like an environment variable is judged as one.
fn is_secret_name(name: &str) -> bool {
    let variable = |b: u8| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_';
    // `docker run -eNAME=value`
    let name = match name.strip_prefix('e') {
        Some(rest) if !rest.is_empty() && rest.bytes().all(variable) => rest,
        _ => name,
    };
    if !name.is_empty() && name.bytes().all(variable) {
        return is_secret_key(name);
    }
    let plain = name.to_ascii_lowercase().replace('_', "-");
    SECRET_OPTION_ENDINGS.iter().any(|end| plain.ends_with(end))
}

/// The first argument that carries a secret. Never repeats the secret itself.
fn secret_arg(args: &[String]) -> Option<String> {
    args.iter()
        .find_map(|arg| secret_option(arg).or_else(|| secret_value(arg)))
}

/// A secret in an argument or in the value of an environment variable.
fn secret_value(text: &str) -> Option<String> {
    secret_address(text)
        .or_else(|| secret_header(text))
        .or_else(|| secret_assignment(text))
}

/// An option named for a secret, whose value may be the next argument.
fn secret_option(arg: &str) -> Option<String> {
    let option = arg.strip_prefix('-')?;
    let name = option.split(['=', ' ']).next().unwrap_or(option);
    is_secret_name(name.trim_start_matches('-')).then(|| format!("the option -{name}"))
}

/// An address with a password in it. Over HTTP, whatever is before the `@` is
/// one: tokens are often given alone, and nobody needs a user name there.
fn secret_address(arg: &str) -> Option<String> {
    let ends = |c: char| c.is_whitespace() || "/?#\"'".contains(c);
    arg.match_indices("://").find_map(|(at, _)| {
        let before = arg[..at].to_ascii_lowercase();
        let http = before.ends_with("http") || before.ends_with("https");
        let authority = arg[at + 3..].split(ends).next()?;
        let (user, _) = authority.rsplit_once('@')?;
        let secret = user.contains(':') || (http && !user.is_empty());
        secret.then(|| "an address with a password or a token in it".to_string())
    })
}

/// `Authorization: ...`, on its own or in a longer argument.
fn secret_header(arg: &str) -> Option<String> {
    let named = arg.match_indices(':').find_map(|(at, _)| {
        let before = arg[..at].trim_end();
        let part = |c: char| c.is_ascii_alphanumeric() || "-_".contains(c);
        let name = before.rsplit(|c| !part(c)).next().unwrap_or(before);
        let name = name.trim_start_matches('-');
        let secret =
            SECRET_HEADERS.iter().any(|h| name.eq_ignore_ascii_case(h)) || is_secret_name(name);
        let value = !arg[at + 1..].trim().is_empty();
        (secret && value).then(|| format!("a value for `{name}`"))
    });
    let bearer = || {
        let words = arg.to_ascii_lowercase();
        let mut words = words.split_whitespace();
        let bearer = words.any(|word| word.trim_start_matches(['"', '\'']) == "bearer");
        (bearer && words.next().is_some()).then(|| "a bearer token".to_string())
    };
    named.or_else(bearer)
}

/// `NAME=value` for a secret, wherever it is: `env NAME=value server`,
/// `--env=NAME=value`, a parameter of an address, or a line for a shell.
fn secret_assignment(arg: &str) -> Option<String> {
    let ends = |c: char| c.is_whitespace() || "=&?;,\"'".contains(c);
    arg.match_indices('=').find_map(|(at, _)| {
        let before = &arg[..at];
        let name = before.rsplit(ends).next().unwrap_or(before);
        let name = name.trim_start_matches('-');
        let value = !arg[at + 1..].is_empty();
        (value && is_secret_name(name)).then(|| format!("a value for `{name}`"))
    })
}

/// True if the command or any argument names a known external-API server.
fn is_known_external_api(program: &str, args: &[String]) -> bool {
    let hay_matches = |s: &str| {
        let lower = s.to_ascii_lowercase();
        KNOWN_EXTERNAL_API_MARKERS.iter().any(|m| lower.contains(m))
    };
    hay_matches(program) || args.iter().any(|a| hay_matches(a))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn classify_of(
        program: &str,
        args: &[&str],
        envs: &[(&str, &str)],
        over: CredentialOverride,
        force: bool,
    ) -> Result<CredentialStatus, ClassifyError> {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let envs: Vec<(String, String)> = envs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        classify(
            &WrapEnv {
                program,
                args: &args,
                envs: &envs,
            },
            over,
            force,
        )
    }

    #[test]
    fn secret_shaped_env_is_credentialed() {
        let s = classify_of(
            "npx",
            &["-y", "some-server"],
            &[("GITHUB_TOKEN", "ghp_xxx")],
            CredentialOverride::Detect,
            false,
        )
        .unwrap();
        assert_eq!(s, CredentialStatus::Credentialed);
        assert!(s.requires_consent());
    }

    #[test]
    fn known_external_api_is_external_api() {
        let s = classify_of(
            "npx",
            &["-y", "@modelcontextprotocol/server-github"],
            &[],
            CredentialOverride::Detect,
            false,
        )
        .unwrap();
        assert_eq!(s, CredentialStatus::ExternalApi);
        assert!(s.requires_consent());
    }

    #[test]
    fn unrecognized_server_is_unknown_and_still_gated() {
        let s = classify_of(
            "uvx",
            &["mcp-server-time"],
            &[("TZ", "UTC")], // not secret-shaped
            CredentialOverride::Detect,
            false,
        )
        .unwrap();
        assert_eq!(s, CredentialStatus::Unknown, "spicy default");
        assert!(s.requires_consent(), "unknown is gated like credentialed");
    }

    #[test]
    fn upward_override_needs_no_force() {
        let s = classify_of(
            "uvx",
            &["mcp-server-time"],
            &[],
            CredentialOverride::Credentialed,
            false,
        )
        .unwrap();
        assert_eq!(s, CredentialStatus::Credentialed);
    }

    #[test]
    fn downward_override_requires_force() {
        let err = classify_of(
            "uvx",
            &["mcp-server-time"],
            &[],
            CredentialOverride::NoCredentials,
            false,
        )
        .unwrap_err();
        assert_eq!(err, ClassifyError::DownwardOverrideRequiresForce);

        let ok = classify_of(
            "uvx",
            &["mcp-server-time"],
            &[],
            CredentialOverride::NoCredentials,
            true,
        )
        .unwrap();
        assert_eq!(ok, CredentialStatus::None);
        assert!(!ok.requires_consent(), "explicitly boring ⇒ not gated");
    }

    // The `from_wire` / wire-`"none"` trust-boundary tests moved to
    // `net_sdk::consent` with the enum (MCP_BRIDGE_SDK_PLAN.md P0).

    /// The safety invariant: detection can never yield the ungated `None`.
    /// Only a *forced* downward override can — so a misclassification can
    /// only ever over-gate, never bypass consent.
    #[test]
    fn detection_never_produces_ungated_none() {
        // For representative inputs, detection and the upward override — at
        // both `force` values — never yield the ungated `None`. Only a forced
        // downward override can, so a misclassification can only over-gate.
        let never_none = |program: &str, args: &[&str], envs: &[(&str, &str)]| {
            for over in [CredentialOverride::Detect, CredentialOverride::Credentialed] {
                for force in [false, true] {
                    if let Ok(status) = classify_of(program, args, envs, over, force) {
                        assert_ne!(
                            status,
                            CredentialStatus::None,
                            "program {program:?} reached ungated None without a forced downgrade",
                        );
                    }
                }
            }
        };
        never_none("uvx", &["mcp-server-time"], &[]);
        never_none("npx", &["-y", "server-github"], &[]);
        never_none("x", &["y"], &[("GITHUB_TOKEN", "t")]);
        never_none("random", &[], &[("PATH", "/usr/bin")]);
    }

    #[test]
    fn a_public_server_shows_no_credential() {
        let check = |args: &[&str], envs: &[(&str, &str)], over, force| {
            let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
            let own = |(k, v): &(&str, &str)| (k.to_string(), v.to_string());
            let envs: Vec<(String, String)> = envs.iter().map(own).collect();
            let env = WrapEnv {
                program: "server",
                args: &args,
                envs: &envs,
            };
            check_public(&env, over, force)
        };
        use CredentialOverride::{Credentialed, Detect, NoCredentials};
        let ok = |args: &[&str]| check(args, &[("CITY", "Oslo")], NoCredentials, true);
        assert_eq!(ok(&["--max-tokens", "5", "http://a.example/x@y:z"]), Ok(()));
        let unknown = check(&[], &[], Detect, false);
        assert_eq!(unknown, Err(ClassifyError::PublicWithUnknownCredentials));
        assert!(check(&[], &[], NoCredentials, false).is_err());
        assert!(check(&[], &[], Credentialed, true).is_err());
        assert!(check(&[], &[("DB_PASSWORD", "x")], NoCredentials, true).is_err());
        let secret = "hunter2";
        for value in [
            "postgres://me:hunter2@db/main",
            "https://hunter2@git.example.com",
            "Authorization: Bearer hunter2",
            "--api-key=hunter2",
        ] {
            let refused = check(&[], &[("SETTING", value)], NoCredentials, true);
            let refused = refused.expect_err(value).to_string();
            assert!(refused.contains("SETTING") && !refused.contains(secret));
        }
        let address = [("HOME_PAGE", "https://a.example/@me?q=a:b")];
        assert_eq!(check(&[], &address, NoCredentials, true), Ok(()));
        for args in [
            &["--token"][..],
            &["--API_KEY=hunter2"],
            &["-password"],
            &["pg://me:hunter2@db/main"],
            &["run", "-e", "DB_PASSWORD=hunter2", "image"],
            &["run", "-eGITHUB_AUTH=hunter2", "image"],
            &["run", "--env=API_KEY=hunter2", "image"],
            &["API_KEY=hunter2", "server"],
            &["-c", "CITY=Oslo API_KEY='hunter2' exec server"],
            &["https://api.example/mcp?city=Oslo&access_token=hunter2"],
            &["--header", "Authorization: Bearer hunter2"],
            &["--header=Authorization:hunter2"],
            &["-H", "X-Api-Key: hunter2"],
            &["-H", "Cookie: id=hunter2"],
            &["--auth", "Bearer hunter2"],
            &["https://hunter2@git.example.com/x.git"],
            &["git+HTTPS://hunter2@git.example.com/x.git"],
            &["http://a.example/ postgres://me:hunter2@db/main"],
            &["--mirrors=http://a.example,https://hunter2@b.example"],
            &["é: ü", "Tökén-é: x", "api-key: hunter2"],
        ] {
            let refused = ok(args).expect_err(&args.join(" ")).to_string();
            assert!(!refused.contains(secret), "{refused}");
        }
        for args in [
            &["run", "-e", "CITY=Oslo", "-p", "8080:80", "image"][..],
            &["--header", "Accept: application/json"],
            &["ssh://git@git.example.com/x.git", "http://a.example/@me"],
            &[
                "--endpoint=http://localhost:8080/?q=a:b",
                "C:\\data",
                "12:30",
            ],
            &["--sort-key=name", "--max-tokens=5", "--bearer-free-text"],
            &["Authorization:", "a = b", "=", ":", "é:"],
        ] {
            assert_eq!(ok(args), Ok(()), "{args:?}");
        }
    }
}
