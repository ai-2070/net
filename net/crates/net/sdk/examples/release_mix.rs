// SPDX-License-Identifier: MIT OR Apache-2.0
//! An organization's nodes, upgraded one at a time: who can call whom while
//! some run the old release and some the new one?
//!
//! ```text
//! cargo run -p net-mesh-sdk --features net,cortex --example release_mix -- \
//!     0.50=<binary> 0.51=<binary> [--accept-non-members]
//! ```
//!
//! A binary is this file, built in the source of that release, where it goes to
//! `sdk/examples/`. Two releases differ in what they offer:
//!
//! ```text
//! cargo rustc -p net-mesh-sdk --features net,cortex --example release_mix -- --cfg release="0.50"
//! ```
//!
//! `new=<binary>` is one without that flag; leave the binary out for this one.
//! Four nodes start with the first release. Each is then stopped and started
//! again with the second, with the same address, keys and directory. After every
//! step each node calls every other. What has to happen is in [`gets_through`].

// `release` is set by hand, and only where an older release is built.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use net::adapter::net::identity::EntityKeypair;
use net::adapter::net::subnet::{
    admission::unix_now_secs, SubnetCredentialSet, SubnetGrant, SubnetRights,
};
use net_sdk::identity::Identity;
use net_sdk::mesh::{Mesh, MeshBuilder};
use net_sdk::org::types::{
    DispatcherScope, NodeAuthority, OrgDispatcherGrant, OrgKeypair, OrgMembershipCert,
    OwnerAudienceCredential,
};
use net_sdk::org::{OrgAccess, OrgCaller, OrgClient, OrgCredentials};
use net_sdk::subnet::{SubnetAuthorityConfig, SubnetRef, TopologySubnetId};
use net_sdk::subnets::SubnetId;

type Error = Box<dyn std::error::Error + Send + Sync>;

const NODES: [&str; 4] = ["gateway", "brake", "dynamics", "cockpit"];
const DAY: u64 = 24 * 60 * 60;
const ZONE: [u8; 2] = [1, 1];
const SMALL: usize = 100;
/// More than one packet holds.
const LARGE: usize = 20_000;
const ONE_CALL_MS: u64 = 1_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Small,
    LargeReply,
    LargeRequest,
    /// To a service that accepts calls from one subnet.
    Subnet,
}

const KINDS: [Kind; 4] = [
    Kind::Small,
    Kind::LargeReply,
    Kind::LargeRequest,
    Kind::Subnet,
];

/// What the release notes say, and where a release has no such service.
/// `anyone`: the upgraded nodes accept sessions from nodes without a certificate.
fn gets_through(from: &str, to: &str, kind: Kind, anyone: bool) -> bool {
    let mixed = (from == "0.50") != (to == "0.50");
    match kind {
        _ if mixed && !anyone => false,
        Kind::LargeReply => !mixed,
        // 0.50 sends no request that is larger than a packet, to anyone.
        Kind::LargeRequest => from != "0.50" && to != "0.50",
        // Only from this release on can a service name its callers' subnets.
        Kind::Subnet => to == "new",
        Kind::Small => true,
    }
}

fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let runtime = tokio::runtime::Runtime::new()?;
    match &*args {
        ["make", directory] => make(Path::new(directory)),
        ["node", directory, name, address, rest @ ..] => {
            let anyone = rest.contains(&"--accept-non-members");
            runtime.block_on(node(Path::new(directory), name, address, anyone))
        }
        _ => upgrade(&args),
    }
}

// ---- a node ----

fn make(directory: &Path) -> Result<(), Error> {
    let org = OrgKeypair::generate();
    let audience = OwnerAudienceCredential::generate(org.org_id());
    let subnets = EntityKeypair::generate();
    let write = |name: &str, what: &str, bytes: &[u8]| {
        std::fs::write(directory.join(format!("{name}.{what}")), bytes)
    };
    write("mesh", "psk", &rand::random::<[u8; 32]>())?;
    write("mesh", "subnets", subnets.entity_id().as_bytes())?;
    for name in NODES {
        let identity = Identity::generate();
        let member = identity.entity_id().clone();
        let cert = OrgMembershipCert::try_issue(&org, member.clone(), 1, DAY)?;
        let grant = OrgDispatcherGrant::try_issue(&org, member.clone(), DispatcherScope::Any, DAY)?;
        let zone = SubnetGrant::try_issue(
            &subnets,
            subnets.entity_id().clone(),
            TopologySubnetId::new(&ZONE),
            0,
            member.clone(),
            SubnetRights::ATTACH,
            1,
            unix_now_secs() - 60,
            DAY,
        )?;
        write(name, "identity", &identity.to_bytes())?;
        write(name, "cert", &cert.to_bytes())?;
        write(name, "grant", &grant.to_bytes())?;
        write(name, "zone", &SubnetCredentialSet::Direct(zone).to_bytes())?;
        let authority = directory.join(name);
        NodeAuthority::adopt_with_audience(&authority, cert, &member, 0, None, &audience)?;
    }
    Ok(())
}

/// Answers with as many bytes as the first four of the request say.
fn answer(request: &[u8]) -> Bytes {
    let length = request.first_chunk().map_or(0, |n| u32::from_le_bytes(*n));
    vec![7; length as usize].into()
}

async fn node(directory: &Path, name: &str, address: &str, anyone: bool) -> Result<(), Error> {
    let read = |name: &str, what: &str| std::fs::read(directory.join(format!("{name}.{what}")));
    let psk: [u8; 32] = read("mesh", "psk")?.try_into().map_err(|_| "a psk")?;
    let subnets: [u8; 32] = read("mesh", "subnets")?.try_into().map_err(|_| "a key")?;
    let seed: [u8; 32] = read(name, "identity")?.try_into().map_err(|_| "a seed")?;
    let identity = Identity::from_seed(seed);
    let authority = net::adapter::net::identity::EntityId::from_bytes(subnets);
    let mut mesh = MeshBuilder::new(address, &psk)?
        .identity(identity.clone())
        .subnet(SubnetId::new(&ZONE))
        .subnet_authority(SubnetAuthorityConfig {
            authority: authority.clone(),
            roots: vec![authority.clone()],
            maximum_grant_lifetime_secs: DAY,
        });
    if anyone {
        #[cfg(not(release = "0.50"))]
        {
            mesh = mesh.session_membership(net_sdk::mesh::SessionMembership::Anyone);
        }
    }
    let mesh = Arc::new(mesh.build().await?);
    let own = NodeAuthority::open(&directory.join(name), identity.entity_id())?;
    mesh.node().install_node_authority(Arc::new(own))?;
    mesh.node().set_owner_cert_emission(true)?;
    mesh.start()?;
    let held = OrgCredentials::new(
        OrgMembershipCert::from_bytes(&read(name, "cert")?)?,
        OrgDispatcherGrant::from_bytes(&read(name, "grant")?)?,
        Vec::new(),
        Vec::new(),
    )?;
    let client = Arc::new(mesh.org(held)?);
    let echo = |_: OrgCaller, request: Bytes| async move { Ok(answer(&request)) };
    let mut served =
        vec![mesh.serve_org_bytes(&format!("{name}.echo"), OrgAccess::SameOrg, echo)?];
    let own_subnet = SubnetRef {
        authority,
        path: TopologySubnetId::new(&ZONE),
    };
    #[cfg(not(any(release = "0.50", release = "0.51")))]
    {
        let echo = |_: OrgCaller, request: Vec<u8>| async move { Ok::<_, String>(request) };
        let zone = format!("{name}.zone");
        served.push(mesh.serve_org_from(
            &zone,
            OrgAccess::SameOrg,
            vec![own_subnet.clone()],
            echo,
        )?);
    }
    mesh.announce_capabilities(Default::default()).await?;
    let hex = mesh.public_key().iter().map(|b| format!("{b:02x}"));
    println!(
        "0 {} {} {}",
        mesh.local_addr(),
        hex.collect::<String>(),
        mesh.node_id()
    );

    let zone = SubnetCredentialSet::from_bytes(&read(name, "zone")?)?;
    let zone = Arc::new((zone, own_subnet));
    let (lines, mut asked) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines().map_while(Result::ok) {
            let _ = lines.send(line);
        }
    });
    while let Some(line) = asked.recv().await {
        let (mesh, client, zone) = (mesh.clone(), client.clone(), zone.clone());
        tokio::spawn(async move {
            let (number, line) = line.split_once(' ').unwrap_or((&line, ""));
            match act(&mesh, &client, &zone, line).await {
                Ok(()) => println!("{number} ok"),
                Err(why) => println!("{number} {}", why.to_string().replace('\n', " ")),
            }
        });
    }
    drop(served);
    // What a stopped process does: it says nothing.
    std::process::exit(0)
}

async fn act(
    mesh: &Mesh,
    client: &OrgClient,
    (zone, own): &(SubnetCredentialSet, SubnetRef),
    line: &str,
) -> Result<(), Error> {
    let words: Vec<_> = line.split(' ').collect();
    match &*words {
        ["connect", address, key, id] => {
            let key: Result<Vec<u8>, _> = (0..32)
                .map(|n| u8::from_str_radix(&key[2 * n..2 * n + 2], 16))
                .collect();
            let key: [u8; 32] = key?.try_into().map_err(|_| "a key")?;
            Ok(mesh.connect_via(address, &key, id.parse()?).await?)
        }
        ["prove", id] => {
            let id = id.parse()?;
            mesh.node().prove_identity_to(id).await?;
            Ok((mesh.node())
                .present_subnet_credentials(
                    id,
                    zone,
                    own.clone(),
                    SubnetRights::ATTACH,
                    Duration::from_secs(2),
                )
                .await?)
        }
        ["call", to, kind, for_ms] => {
            let until = Instant::now() + Duration::from_millis(for_ms.parse()?);
            loop {
                match call(client, to, kind).await {
                    Err(why) if Instant::now() > until => return Err(why),
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                    Ok(()) => return Ok(()),
                }
            }
        }
        _ => Err("what?".into()),
    }
}

async fn call(client: &OrgClient, to: &str, kind: &str) -> Result<(), Error> {
    let (request, reply) = match kind {
        "LargeReply" => (SMALL, LARGE),
        "LargeRequest" => (LARGE, SMALL),
        _ => (SMALL, SMALL),
    };
    if kind == "Subnet" {
        let sent = vec![7_u8; SMALL];
        let service = format!("{to}.zone");
        let within = Duration::from_millis(ONE_CALL_MS);
        let got =
            tokio::time::timeout(within, client.call::<_, Vec<u8>>(&service, &sent)).await??;
        return (got == sent).then_some(()).ok_or("another answer".into());
    }
    let mut sent = vec![0; request];
    sent[..4].copy_from_slice(&(reply as u32).to_le_bytes());
    let service = format!("{to}.echo");
    let got = client.call_bytes_deadline(&service, sent.into(), ONE_CALL_MS, 0);
    let got = got.await?;
    (got.len() == reply)
        .then_some(())
        .ok_or("another answer".into())
}

// ---- the upgrade ----

struct Running {
    release: String,
    process: Child,
    asks: ChildStdin,
    answers: Receiver<(u64, String)>,
    /// Address, key and id.
    contact: String,
    next: u64,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Running {
    fn start(
        (release, binary): &(String, PathBuf),
        directory: &Path,
        name: &str,
        address: &str,
        anyone: bool,
    ) -> Result<Self, Error> {
        let mut process = Command::new(binary)
            .arg("node")
            .arg(directory)
            .args([name, address])
            .args(anyone.then_some("--accept-non-members"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let asks = process.stdin.take().ok_or("no stdin")?;
        let said = BufReader::new(process.stdout.take().ok_or("no stdout")?);
        let (tell, answers) = channel();
        std::thread::spawn(move || {
            for line in said.lines().map_while(Result::ok) {
                if let Some((number, answer)) = line.split_once(' ') {
                    let _ = tell.send((number.parse().unwrap_or(0), answer.to_owned()));
                }
            }
        });
        let mut running = Self {
            release: release.clone(),
            process,
            asks,
            answers,
            contact: String::new(),
            next: 0,
        };
        running.contact = (running.answers.recv_timeout(Duration::from_secs(20))?).1;
        Ok(running)
    }

    fn ask(&mut self, what: &str) -> Result<u64, Error> {
        self.next += 1;
        writeln!(self.asks, "{} {what}", self.next)?;
        Ok(self.next)
    }

    /// The answers to everything asked so far that was not collected yet.
    fn collect(&mut self, mut asked: Vec<u64>) -> Result<BTreeMap<u64, String>, Error> {
        let mut answers = BTreeMap::new();
        while !asked.is_empty() {
            let (number, answer) = self.answers.recv_timeout(Duration::from_secs(40))?;
            asked.retain(|n| *n != number);
            answers.insert(number, answer);
        }
        Ok(answers)
    }
}

fn upgrade(args: &[&str]) -> Result<(), Error> {
    let anyone = args.contains(&"--accept-non-members");
    let releases: Vec<(String, PathBuf)> = (args.iter())
        .filter(|arg| !arg.starts_with("--"))
        .map(|arg| match arg.split_once('=') {
            Some((release, binary)) => Ok((release.to_owned(), binary.into())),
            None => Ok((arg.to_string(), std::env::current_exe()?)),
        })
        .collect::<Result<_, Error>>()?;
    let [old, new] = &*releases else {
        return Err("give me two releases, like 0.51=<binary> new".into());
    };
    let directory = tempfile::tempdir()?;
    let directory = directory.path();
    let made = Command::new(&old.1).arg("make").arg(directory).status()?;
    if !made.success() {
        return Err("no organization".into());
    }
    println!(
        "from {} to {}{}",
        old.0,
        new.0,
        if anyone {
            ", which accepts non-members"
        } else {
            ""
        }
    );
    let mut on: BTreeMap<&str, Running> = BTreeMap::new();
    for name in NODES {
        let node = Running::start(old, directory, name, "127.0.0.1:0", anyone)?;
        on.insert(name, node);
        join(&mut on, name)?;
    }
    let mut wrong = check(&mut on, "nobody", anyone)?;
    for name in NODES {
        let before = on.remove(name).ok_or("it is off")?;
        let address = before
            .contact
            .split(' ')
            .next()
            .ok_or("no address")?
            .to_owned();
        drop(before);
        on.insert(
            name,
            Running::start(new, directory, name, &address, anyone)?,
        );
        join(&mut on, name)?;
        wrong += check(&mut on, name, anyone)?;
    }
    if anyone {
        for name in NODES {
            let before = on.remove(name).ok_or("it is off")?;
            let address = before
                .contact
                .split(' ')
                .next()
                .ok_or("no address")?
                .to_owned();
            drop(before);
            on.insert(name, Running::start(new, directory, name, &address, false)?);
            join(&mut on, name)?;
        }
        wrong += check(&mut on, "everyone, and members only again", false)?;
    }
    match wrong {
        0 => Ok(()),
        wrong => Err(format!("{wrong} calls went differently than the release notes say").into()),
    }
}

/// `name` calls the others up. Where that is refused the calls will tell.
fn join(on: &mut BTreeMap<&str, Running>, name: &str) -> Result<(), Error> {
    let others: Vec<_> = (on.iter())
        .filter(|(other, _)| **other != name)
        .map(|(other, node)| (other.to_string(), node.contact.clone()))
        .collect();
    let own = on[name].contact.clone();
    let id = |contact: &str| contact.rsplit(' ').next().unwrap_or("").to_owned();
    for (what, back) in [("connect", false), ("prove", true)] {
        let node = on.get_mut(name).ok_or("it is off")?;
        let asked = (others.iter())
            .map(|(_, contact)| match back {
                true => node.ask(&format!("{what} {}", id(contact))),
                false => node.ask(&format!("{what} {contact}")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        node.collect(asked)?;
        for (other, _) in others.iter().filter(|_| back) {
            let other = on.get_mut(&**other).ok_or("it is off")?;
            let asked = other.ask(&format!("{what} {}", id(&own)))?;
            other.collect(vec![asked])?;
        }
    }
    Ok(())
}

/// Everyone calls everyone. Returns how many calls went differently than they
/// should.
fn check(on: &mut BTreeMap<&str, Running>, upgraded: &str, anyone: bool) -> Result<usize, Error> {
    let releases: BTreeMap<_, _> = (on.iter())
        .map(|(name, node)| (*name, node.release.clone()))
        .collect();
    let mut asked = Vec::new();
    for (from, node) in on.iter_mut() {
        for (to, kind) in (NODES.iter()).flat_map(|to| KINDS.map(|kind| (*to, kind))) {
            if to == *from {
                continue;
            }
            let should = gets_through(&node.release, &releases[to], kind, anyone);
            // What should not get through has to fail for a while.
            let for_ms = if should { 15_000 } else { 1_500 };
            let number = node.ask(&format!("call {to} {kind:?} {for_ms}"))?;
            asked.push((*from, to, kind, should, number));
        }
    }
    let mut answers = BTreeMap::new();
    for (from, node) in on.iter_mut() {
        let numbers = asked.iter().filter(|a| a.0 == *from).map(|a| a.4).collect();
        answers.insert(*from, node.collect(numbers)?);
    }
    println!("upgraded: {upgraded}");
    let mut wrong = 0;
    let mut table: BTreeMap<_, (usize, usize)> = BTreeMap::new();
    // How a caller learns that it does not get through.
    let mut refusals = BTreeMap::new();
    for (from, to, kind, should, number) in asked {
        let answer = &answers[from][&number];
        let cell = (releases[from].clone(), releases[to].clone(), kind);
        if answer != "ok" && !should && kind != Kind::Subnet {
            refusals.entry(cell.clone()).or_insert(answer);
        }
        let (through, all) = table.entry(cell).or_default();
        *through += usize::from(answer == "ok");
        *all += 1;
        if (answer == "ok") != should {
            wrong += 1;
            println!("  WRONG: {from} to {to}, {kind:?}: {answer}");
        }
    }
    for from_to in table
        .keys()
        .map(|(from, to, _)| (from, to))
        .collect::<std::collections::BTreeSet<_>>()
    {
        let cells = (table.iter())
            .filter(|((from, to, _), _)| (from, to) == from_to)
            .map(|((_, _, kind), (through, all))| format!("{kind:?} {through}/{all}"));
        let cells: Vec<_> = cells.collect();
        println!("  {} calls {}: {}", from_to.0, from_to.1, cells.join(", "));
    }
    for ((from, to, kind), answer) in refusals {
        println!("    {from} to {to}, {kind:?}: {answer:.150}");
    }
    Ok(wrong)
}
