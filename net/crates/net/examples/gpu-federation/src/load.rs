// SPDX-License-Identifier: MIT OR Apache-2.0
//! The same conversations sent three ways, to see what routing is worth on
//! real servers. All three travel through Net, so what differs is only who
//! chooses the site.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::{json, Value};

use crate::federation::{Answer, Error, InferEvent, InferRequest, Ingress};
use crate::nodes::IngressFile;
use crate::server::word;

pub struct Load {
    /// People chatting at once. Each reads an answer and thinks before the
    /// next message.
    pub users: usize,
    /// How long each way runs in each round.
    pub seconds: u64,
    pub rounds: usize,
    pub seed: u64,
}

impl Default for Load {
    fn default() -> Self {
        Self {
            users: 8,
            seconds: 60,
            rounds: 2,
            seed: 1,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Way {
    /// Every request to the next site.
    Requests,
    /// Every conversation to the next site, where it stays.
    Conversations,
    Net,
}

const WAYS: [Way; 3] = [Way::Requests, Way::Conversations, Way::Net];

impl Way {
    fn name(self) -> &'static str {
        match self {
            Self::Requests => "requests in turn",
            Self::Conversations => "conversations in turn",
            Self::Net => "routed by Net",
        }
    }
}

/// How long the sites may take to be there before the start.
const READY_WITHIN: Duration = Duration::from_secs(20);
/// How long a request may wait for a place before it counts as failed.
const GIVE_UP: Duration = Duration::from_secs(120);

/// What came of the requests of one way.
#[derive(Default)]
struct Results {
    first_word: Vec<Duration>,
    whole: Vec<Duration>,
    tokens_in: u64,
    tokens_out: u64,
    cached: u64,
    failed: usize,
    /// Answers per site.
    sites: BTreeMap<String, usize>,
    took: Duration,
}

impl Results {
    fn add(&mut self, other: Results) {
        self.first_word.extend(other.first_word);
        self.whole.extend(other.whole);
        self.tokens_in += other.tokens_in;
        self.tokens_out += other.tokens_out;
        self.cached += other.cached;
        self.failed += other.failed;
        for (site, answers) in other.sites {
            *self.sites.entry(site).or_default() += answers;
        }
    }

    fn row(&self, way: Way) -> String {
        let at = |times: &[Duration], percent: usize| {
            let mut times = times.to_vec();
            times.sort();
            let time = times.get(times.len() * percent / 100);
            time.map_or(0.0, |time| time.as_secs_f64())
        };
        let cached = 100.0 * self.cached as f64 / self.tokens_in.max(1) as f64;
        let speed = self.tokens_out as f64 / self.took.as_secs_f64().max(1e-9);
        let sites = self.sites.iter().map(|(site, n)| format!("{site} {n}"));
        format!(
            "  {:<22} {:>7} {:>6.2} s {:>6.2} s {:>6.2} s {:>7.2} s {speed:>9.0} {cached:>6.0}% \
             {:>6}  {}",
            way.name(),
            self.first_word.len(),
            at(&self.first_word, 50),
            at(&self.first_word, 95),
            at(&self.first_word, 99),
            at(&self.whole, 50),
            self.failed,
            sites.collect::<Vec<_>>().join(", "),
        )
    }
}

const HEADER: &str = "                         answers      p50      p95      p99    whole  \
                      tokens/s  cached failed  by site";

/// Run it from the ingress's machine and file, with the sites running and the
/// ingress not.
pub async fn run(path: &Path, model: &str, load: &Load) -> Result<(), Error> {
    let file = IngressFile::read(path)?;
    let ingress = Arc::new(file.join(path, &[model.to_string()]).await?);
    let sites: Vec<u64> = file.sites().map(|(_, _, id)| id).collect();
    let begun = Instant::now();
    let there = |id: &u64| ingress.models_of(*id).iter().any(|m| m == model);
    while !(sites.iter().all(there) && ingress.seen(model) == sites.len()) {
        if begun.elapsed() > READY_WITHIN {
            return Err("not every site is there: `check ingress` says what is wrong".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let minutes = (load.seconds as usize * load.rounds * WAYS.len()).div_ceil(60);
    println!(
        "{} users on {} sites, {} rounds of {} s for each way: about {minutes} minutes",
        load.users,
        sites.len(),
        load.rounds,
        load.seconds
    );
    println!("Time to the first word, and to the whole answer (median).\n{HEADER}");
    let mut totals: BTreeMap<Way, Results> = BTreeMap::new();
    for round in 0..load.rounds {
        println!("round {}", round + 1);
        // Each goes first once, in case the machines warm up or slow down.
        for turn in 0..WAYS.len() {
            let way = WAYS[(turn + round) % WAYS.len()];
            let results = one_way(&ingress, model, &sites, way, load, round).await?;
            println!("{}", results.row(way));
            let total = totals.entry(way).or_default();
            total.took += results.took;
            total.add(results);
        }
    }
    println!("all rounds");
    for (way, results) in &totals {
        println!("{}", results.row(*way));
    }
    println!("A difference no larger than that between two rounds of the same way is noise.");
    if totals.values().any(|results| results.first_word.is_empty()) {
        return Err("one way got no answers at all".into());
    }
    Ok(())
}

async fn one_way(
    ingress: &Arc<Ingress>,
    model: &str,
    sites: &[u64],
    way: Way,
    load: &Load,
    round: usize,
) -> Result<Results, Error> {
    let turn = Arc::new(AtomicUsize::new(0));
    let begun = Instant::now();
    let until = begun + Duration::from_secs(load.seconds);
    let mut users = Vec::new();
    for user in 0..load.users {
        // The same people with the same questions, whichever way they go.
        let seed = load.seed ^ ((round as u64) << 32) ^ ((user as u64) << 48);
        let user = User {
            ingress: ingress.clone(),
            model: model.to_string(),
            sites: sites.to_vec(),
            way,
            turn: turn.clone(),
            rng: StdRng::seed_from_u64(seed),
            until,
            results: Results::default(),
        };
        users.push(tokio::spawn(user.chat()));
    }
    let mut results = Results::default();
    for user in users {
        results.add(user.await?);
    }
    results.took = begun.elapsed();
    Ok(results)
}

struct User {
    ingress: Arc<Ingress>,
    model: String,
    sites: Vec<u64>,
    way: Way,
    turn: Arc<AtomicUsize>,
    rng: StdRng,
    until: Instant,
    results: Results,
}

const WORDS: [&str; 24] = [
    "river", "engine", "paper", "winter", "market", "signal", "garden", "copper", "window",
    "travel", "number", "forest", "letter", "bridge", "summer", "planet", "carbon", "island",
    "mirror", "harbor", "yellow", "silent", "ticket", "orange",
];

impl User {
    fn text(&mut self, words: usize) -> String {
        let mut word = |_| WORDS[self.rng.random_range(0..WORDS.len())];
        (0..words).map(&mut word).collect::<Vec<_>>().join(" ")
    }

    /// Conversations one after the other until time is up.
    async fn chat(mut self) -> Results {
        // Not everyone at the same moment.
        let late = Duration::from_millis(self.rng.random_range(0..3_000));
        tokio::time::sleep(late).await;
        while Instant::now() < self.until {
            self.conversation().await;
        }
        self.results
    }

    /// At most about 3,000 tokens, to fit a context window of 4,096.
    async fn conversation(&mut self) {
        // As many short documents as long ones, on a scale of factors.
        let words = 100.0 * 15f64.powf(self.rng.random::<f64>());
        let document = self.text(words as usize);
        let turns = self.rng.random_range(2..=5);
        // Drawn anew each time, so that no run finds the last one's prompts in
        // a server's cache.
        let id: u64 = rand::random();
        let mut messages = vec![json!({"role": "system",
            "content": format!("Note {id}. Refer to this text: {document}")})];
        let home = self.sites[self.turn.fetch_add(1, Ordering::Relaxed) % self.sites.len()];
        for _ in 0..turns {
            let words = self.rng.random_range(5..40);
            let question = self.text(words);
            let longest = self.rng.random_range(32..=192);
            let think = -3.0 * (1.0 - self.rng.random::<f64>()).ln();
            messages.push(json!({"role": "user", "content":
                format!("Tell me at length about: {question}")}));
            match self.ask(id, home, &messages, longest).await {
                Ok(said) => messages.push(json!({"role": "assistant", "content": said})),
                Err(error) => {
                    if self.results.failed == 0 {
                        eprintln!("a request failed: {error}");
                    }
                    self.results.failed += 1;
                    // As a client would, rather than fail as fast as it can.
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    return;
                }
            }
            if Instant::now() >= self.until {
                return;
            }
            tokio::time::sleep(Duration::from_secs_f64(think.min(10.0))).await;
        }
    }

    async fn ask(
        &mut self,
        id: u64,
        home: u64,
        messages: &[Value],
        longest: u32,
    ) -> Result<String, Error> {
        let content = messages.iter().filter_map(|m| m["content"].as_str());
        let words: usize = content.map(|text| text.split_whitespace().count()).sum();
        let request = InferRequest {
            tokens_in: words as u32,
            tokens_out: longest,
            conversation: Some(id),
            body: Some(
                json!({"model": self.model, "messages": messages, "max_tokens": longest,
                    "stream": true, "stream_options": {"include_usage": true}})
                .to_string(),
            ),
        };
        let asked = Instant::now();
        let mut answer = tokio::time::timeout(GIVE_UP, self.open(home, &request))
            .await
            .map_err(|_| "no site had room for two minutes")??;
        let (mut said, mut first_word) = (String::new(), None);
        while let Some(event) = answer.next().await {
            match event? {
                InferEvent::Chunk { data, .. } => {
                    let text = word(&data);
                    if !text.is_empty() {
                        first_word.get_or_insert_with(|| asked.elapsed());
                        said.push_str(&text);
                    }
                    let usage: Value = serde_json::from_str(&data).unwrap_or_default();
                    let read = usage["usage"]["prompt_tokens"].as_u64();
                    self.results.tokens_in += read.unwrap_or(0);
                }
                InferEvent::Done {
                    site,
                    tokens_out,
                    cached,
                    ..
                } => {
                    self.results.tokens_out += u64::from(tokens_out);
                    self.results.cached += u64::from(cached);
                    *self.results.sites.entry(site).or_default() += 1;
                }
                InferEvent::Rejected { status, body } => {
                    return Err(format!("{status}: {body}").into())
                }
                _ => {}
            }
        }
        let whole = asked.elapsed();
        self.results.first_word.push(first_word.unwrap_or(whole));
        self.results.whole.push(whole);
        Ok(said)
    }

    /// Wait for a place as long as it takes, in every way alike.
    async fn open(&self, home: u64, request: &InferRequest) -> Result<Answer, Error> {
        let site = match self.way {
            Way::Requests => {
                self.sites[self.turn.fetch_add(1, Ordering::Relaxed) % self.sites.len()]
            }
            Way::Conversations => home,
            Way::Net => loop {
                let backoff = Duration::from_millis(50);
                match self.ingress.open(&self.model, request, 5, backoff).await? {
                    Ok(answer) => return Ok(answer),
                    Err(_) => tokio::time::sleep(backoff).await,
                }
            },
        };
        self.ingress.open_at(site, &self.model, request).await
    }
}
