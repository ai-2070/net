// SPDX-License-Identifier: MIT OR Apache-2.0
//! What could keep a node from working on its machine, tried one by one.

use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::json;

use crate::federation::{Error, InferEvent, InferRequest, Ingress};
use crate::nodes::{IngressFile, SiteFile};
use crate::server::{Server, ServerConfig};

/// How long a site may take to answer the ingress. It dials every second or
/// so, and a firewall that drops packets says nothing.
const ANSWERS_WITHIN: Duration = Duration::from_secs(10);

/// Prints each finding, and remembers whether any was bad.
#[derive(Default)]
struct Findings {
    bad: bool,
}

impl Findings {
    fn good(&mut self, what: impl std::fmt::Display) {
        println!("  ok    {what}");
    }

    /// It works, but not as well as it could.
    fn poor(&mut self, what: impl std::fmt::Display, fix: &str) {
        println!("  note  {what}\n        {fix}");
    }

    fn bad(&mut self, what: impl std::fmt::Display, fix: &str) {
        self.bad = true;
        println!("  FAIL  {what}\n        {fix}");
    }

    /// The last line, and whether all is well.
    fn end(self, next: &str) -> bool {
        println!("{}", if self.bad { "Not ready." } else { next });
        !self.bad
    }
}

/// Everything about a site that its own machine can tell. The site must not be
/// running. Returns whether it is ready.
pub async fn site(path: &Path, config: ServerConfig) -> Result<bool, Error> {
    let mut found = Findings::default();
    let file = SiteFile::read(path)?;
    println!("site {}", file.name);
    match file.good_for() {
        Ok(good) => found.good(format!("the file is {good}")),
        Err(error) => found.bad(format!("the file: {error}"), "Nodes refuse it until then."),
    }

    let port = file.port();
    match std::net::UdpSocket::bind(("0.0.0.0", port)) {
        Ok(_) => found.good(format!("UDP port {port} is free")),
        Err(error) => found.bad(
            format!("UDP port {port}: {error}"),
            "Stop the site if it is running, or whatever else has the port.",
        ),
    }

    let (url, claimed) = (config.url.clone(), config.slots);
    match Server::connect(config).await {
        Err(error) => found.bad(
            format!("the server: {error}"),
            "Check that it is running, its URL up to and without /v1, and the model's name.",
        ),
        Ok(server) => {
            found.good(format!("{url} has the model"));
            measure(&mut found, &server, claimed).await;
        }
    }
    let next = format!(
        "Ready. Start the site, then run `check ingress` on the ingress's machine:\n\
         only that shows whether a firewall lets UDP port {port} through."
    );
    Ok(found.end(&next))
}

async fn measure(found: &mut Findings, server: &Server, claimed: usize) {
    match server.measure().await {
        Some(speeds) => found.good(format!(
            "it reads {} and writes {} tokens a second",
            speeds.reads, speeds.writes
        )),
        None => found.bad(
            "it did not answer the requests that measure its speed",
            "Send it one yourself, and read its log.",
        ),
    }
    // Enough to notice a server that runs more than was said.
    let sent = (2 * claimed).min(claimed + 8);
    match server.count_slots(sent).await {
        Some(slots) if slots == claimed => found.good(format!("it runs {slots} requests at once")),
        Some(slots) => {
            let or_more = if slots == sent { " or more" } else { "" };
            found.poor(
                format!("it runs {slots}{or_more} requests at once, not {claimed}"),
                "Change the last number of --server, or the server's own setting, so they \
                 agree. Waits are estimated from it.",
            );
        }
        None => found.poor(
            "could not tell how many requests it runs at once",
            "Make sure that the last number of --server is right.",
        ),
    }
}

/// Reach every site from the ingress's machine and have each answer a request.
/// The sites must be running and the ingress must not. Returns whether all of
/// them are ready.
pub async fn ingress(path: &Path, models: &[String]) -> Result<bool, Error> {
    let mut found = Findings::default();
    let file = IngressFile::read(path)?;
    println!("ingress");
    match file.good_for() {
        Ok(good) => found.good(format!("the file is {good}")),
        Err(error) => found.bad(format!("the file: {error}"), "Nodes refuse it until then."),
    }
    let ingress = file.join(path, models).await?;
    let node = ingress.node().node().clone();
    let begun = Instant::now();
    let connected = |id: u64| node.direct_round_trip(id).is_some();
    while !file.sites().all(|(_, _, id)| connected(id)) && begun.elapsed() < ANSWERS_WITHIN {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for (name, address, id) in file.sites() {
        println!("site {name}");
        let Some(trip) = node.direct_round_trip(id) else {
            let port = address.rsplit(':').next().unwrap_or_default();
            found.bad(
                format!("no answer from {address}"),
                &format!(
                    "In this order: is the site running; is {address} its machine's address now \
                     (edit {} if not);\n        does its firewall allow UDP port {port}, and is \
                     the network Private in Windows;\n        and are both files from the same \
                     run of init.",
                    path.display()
                ),
            );
            continue;
        };
        let trip = trip.as_secs_f64() * 1e3;
        found.good(format!("{address} answers in {trip:.1} ms"));
        for model in models {
            answers(&mut found, &ingress, id, model).await;
        }
    }
    Ok(found.end("Ready. Start the ingress."))
}

/// Have `site` answer one short request for `model`.
async fn answers(found: &mut Findings, ingress: &Ingress, site: u64, model: &str) {
    let begun = Instant::now();
    let announces = || ingress.models_of(site).iter().any(|m| m == model);
    while !announces() && begun.elapsed() < ANSWERS_WITHIN {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if !announces() {
        let offers = ingress.models_of(site);
        found.bad(
            format!("it does not serve {model:?}, only {offers:?}"),
            "Give --model the same name on every machine.",
        );
        return;
    }
    // What lets this node call it can arrive a moment after.
    let answered = loop {
        let asked = Instant::now();
        match ask(ingress, site, model).await {
            Ok(()) => break Ok(asked.elapsed()),
            Err(error) if begun.elapsed() > ANSWERS_WITHIN => break Err(error),
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    };
    match answered {
        Ok(took) => {
            let speed = match ingress.reading_speed(site, model) {
                Some(speed) => format!(", and reads {speed} tokens a second"),
                None => String::new(),
            };
            let took = took.as_millis();
            found.good(format!("it answers for {model:?} in {took} ms{speed}"));
        }
        Err(error) => {
            found.bad(
                format!("a request for {model:?} failed: {error}"),
                "See what the site printed, and run `check site` there.",
            );
            return;
        }
    }
    let begun = Instant::now();
    while !ingress.sees(site, model) && begun.elapsed() < ANSWERS_WITHIN {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if ingress.sees(site, model) {
        found.good(format!("it says how long {model:?} would take to start"));
    } else {
        found.bad(
            format!("it does not say how long {model:?} would take to start"),
            "Requests would be routed without knowing its load. Run the same build on every \
             machine.",
        );
    }
}

async fn ask(ingress: &Ingress, site: u64, model: &str) -> Result<(), Error> {
    let body = json!({"model": model, "max_tokens": 1,
        "messages": [{"role": "user", "content": "Say yes."}]});
    let request = InferRequest {
        tokens_in: 2,
        tokens_out: 1,
        conversation: None,
        body: Some(body.to_string()),
    };
    let mut answer = ingress.open_at(site, model, &request).await?;
    while let Some(event) = answer.next().await {
        if let InferEvent::Rejected { status, body } = event? {
            return Err(format!("{status}: {body}").into());
        }
    }
    Ok(())
}
