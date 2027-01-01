// SPDX-License-Identifier: MIT OR Apache-2.0
//! Where a function may be. Whoever registers an endpoint makes the forward
//! connect to it, so it has to be on a host that both the credential's scope and
//! the operator allow.

use std::net::SocketAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use url::{Host, Url};

use crate::contract::Code;
use crate::scope::is_host;

/// The longest endpoint URL.
pub const MAX_ENDPOINT_BYTES: usize = 2048;

/// A host that the operator vouches for. It is not looked up: connections go to
/// `addr`, which may be a private address and any port.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateHost {
    /// Its name, as its certificate has it.
    pub host: String,
    /// Where it is.
    pub addr: SocketAddr,
    /// The certificate that its own was signed with, PEM, if that is not public.
    #[serde(default)]
    pub root: Option<PathBuf>,
}

/// The operator's rule for endpoints. By default there can be none.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostPolicy {
    /// Public hosts: a whole name, or `*.` and the end of one.
    #[serde(default)]
    pub public: Vec<String>,
    /// Hosts on a private network.
    #[serde(default)]
    pub private: Vec<PrivateHost>,
}

impl HostPolicy {
    pub(crate) fn check(&self) -> Result<(), String> {
        for name in &self.public {
            let rest = name.strip_prefix("*.").unwrap_or(name);
            // `*.com` is hardly meant.
            if !is_host(rest) {
                return Err(format!(
                    "`hosts`: '{name}' is not a name or '*.' and a name"
                ));
            }
        }
        match self.private.iter().find(|p| !is_host(&p.host)) {
            Some(p) => Err(format!("`hosts`: '{}' is not a name", p.host)),
            None => Ok(()),
        }
    }

    /// The entry for a private host.
    pub fn private(&self, host: &str) -> Option<&PrivateHost> {
        self.private.iter().find(|p| p.host == host)
    }

    fn allows(&self, host: &str) -> bool {
        self.private(host).is_some()
            || self.public.iter().any(|name| match name.strip_prefix('*') {
                // With its dot, so that `*.a.b` is not about `xa.b`.
                Some(end) => host.len() > end.len() && host.ends_with(end),
                None => name == host,
            })
    }
}

/// An endpoint that was checked against the operator's rule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endpoint {
    /// Where to post.
    pub url: Url,
    /// Its host.
    pub host: String,
}

impl Endpoint {
    /// Read an endpoint. Whether the credential's scope has its host is for the
    /// ledger to say.
    pub fn read(text: &str, policy: &HostPolicy) -> Result<Self, Code> {
        if text.len() > MAX_ENDPOINT_BYTES {
            return Err(Code::Malformed);
        }
        let url = Url::parse(text).map_err(|_| Code::Malformed)?;
        let Some(Host::Domain(host)) = url.host() else {
            return Err(Code::HostNotAllowed);
        };
        if url.scheme() != "https"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(Code::Malformed);
        }
        if !is_host(host) || !policy.allows(host) {
            return Err(Code::HostNotAllowed);
        }
        // The port of a private host is the operator's to say, in its `addr`. The URL
        // has none there, either, and the connection goes to the operator's.
        if url.port().is_some() {
            return Err(Code::HostNotAllowed);
        }
        let host = host.to_string();
        Ok(Self { url, host })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> HostPolicy {
        let policy = HostPolicy {
            public: vec![
                "*.lambda-url.eu-west-1.on.aws".into(),
                "fn.example.com".into(),
            ],
            private: vec![PrivateHost {
                host: "fn.internal".into(),
                addr: "127.0.0.1:8443".parse().unwrap(),
                root: None,
            }],
        };
        policy.check().unwrap();
        policy
    }

    #[test]
    fn an_endpoint_is_on_an_allowed_host() {
        for good in [
            "https://abc.lambda-url.eu-west-1.on.aws/",
            "https://fn.example.com/a?b=c",
            "https://fn.example.com:443/",
            "https://fn.internal/",
        ] {
            assert!(Endpoint::read(good, &policy()).is_ok(), "{good}");
        }
        for bad in [
            "https://lambda-url.eu-west-1.on.aws/",
            "https://x-lambda-url.eu-west-1.on.aws/",
            "https://abc.lambda-url.eu-west-1.on.aws.evil.example/",
            "https://a.fn.example.com/",
            "https://other.example/",
            "https://fn.example.com:8443/",
            "https://fn.internal:8443/",
            "https://fn.example.com./",
            "https://169.254.169.254/latest/meta-data",
            "https://0x7f.1/",
            "https://2130706433/",
            "https://[::1]/",
            "https://localhost/",
        ] {
            assert_eq!(
                Endpoint::read(bad, &policy()),
                Err(Code::HostNotAllowed),
                "{bad}"
            );
        }
        for bad in [
            "http://fn.example.com/",
            "ftp://fn.example.com/",
            "https://u:p@fn.example.com/",
            "https://fn.example.com/#x",
            "fn.example.com",
            "",
        ] {
            assert_eq!(
                Endpoint::read(bad, &policy()),
                Err(Code::Malformed),
                "{bad}"
            );
        }
    }

    #[test]
    fn nothing_is_allowed_by_default() {
        let none = HostPolicy::default();
        let got = Endpoint::read("https://fn.example.com/", &none);
        assert_eq!(got, Err(Code::HostNotAllowed));
        for bad in ["*", "*.com", "https://a.b", "a.b:1", "a.*.b"] {
            let policy = HostPolicy {
                public: vec![bad.into()],
                private: vec![],
            };
            assert!(policy.check().is_err(), "{bad}");
        }
    }
}
