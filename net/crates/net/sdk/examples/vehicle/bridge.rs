//! A sensor that sends its values by itself, and the bridge between its bus and
//! one reader on the network.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use net_sdk::mesh::Mesh;
use net_sdk::{Reliability, StreamConfig};

use super::topology::Error;

/// Frames that wait in the controller. What the bus brings after that is lost.
const MAILBOX: usize = 64;
/// More than a CAN bus can carry: at 1 Mbit/s that is about 9,000 frames.
const FLOOD_PER_MS: u64 = 20;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Crossed {
    /// What the sensor sent, and what of it the controller had no room for.
    pub frames: u64,
    pub overrun: u64,
    /// What the bridge put on the network.
    pub sent: u64,
}

/// Let a sensor send for `time`: once per `period`, or as a flood. The bridge
/// passes on one value per period, or, without its limit, every one it gets.
pub async fn run(
    mesh: &Mesh,
    (to, stream): (u64, u64),
    period: Duration,
    (flood, limited): (bool, bool),
    time: Duration,
) -> Result<Crossed, Error> {
    let config = StreamConfig::new().with_reliability(Reliability::FireAndForget);
    let open = mesh.open_stream(to, stream, config)?;
    let (bus, mut mailbox) = tokio::sync::mpsc::channel::<u64>(MAILBOX);
    let stop = Arc::new(AtomicBool::new(false));
    let sensor = std::thread::spawn({
        let stop = stop.clone();
        // It is not the computer's: so it does not run on its workers.
        move || {
            let (mut frames, mut overrun) = (0, 0);
            let (each, at_once) = match flood {
                true => (Duration::from_millis(1), FLOOD_PER_MS),
                false => (period, 1),
            };
            let mut due = Instant::now();
            while !stop.load(Ordering::Relaxed) {
                for _ in 0..at_once {
                    frames += 1;
                    overrun += u64::from(bus.try_send(frames).is_err());
                }
                // A bus does not catch up on what it did not send.
                due = (due + each).max(Instant::now());
                std::thread::sleep(due.saturating_duration_since(Instant::now()));
            }
            (frames, overrun)
        }
    });
    // One value per period on average, and two at once at most: a bus is late now
    // and then, and on time again after that.
    const AT_ONCE: f64 = 2.0;
    let (begun, mut sent) = (Instant::now(), 0);
    let (mut may_send, mut counted) = (AT_ONCE, begun);
    while begun.elapsed() < time {
        let Ok(frame) = tokio::time::timeout(period, mailbox.recv()).await else {
            continue;
        };
        let Some(frame) = frame else { break };
        let now = Instant::now();
        let more = (now - counted).as_secs_f64() / period.as_secs_f64();
        (may_send, counted) = (AT_ONCE.min(may_send + more), now);
        if limited && may_send < 1.0 {
            continue;
        }
        may_send -= 1.0;
        let value = Bytes::copy_from_slice(&frame.to_le_bytes());
        sent += u64::from(mesh.send_on_stream(&open, &[value]).await.is_ok());
    }
    stop.store(true, Ordering::Relaxed);
    drop(mailbox);
    let (frames, overrun) =
        (tokio::task::spawn_blocking(move || sensor.join()).await?).map_err(|_| "the sensor")?;
    Ok(Crossed {
        frames,
        overrun,
        sent,
    })
}
