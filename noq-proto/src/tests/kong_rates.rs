//! Kong patch: the speed control on roads as Kong meets them, in virtual time: a home radio that
//! delays packets and loses them in runs, a long road with losses, a line that becomes slower or
//! longer during a transfer.

use alloc::{sync::Arc, vec, vec::Vec};

use bytes::Bytes;
use rand::{RngExt, SeedableRng, rngs::StdRng};

use super::util::{BwLimitConfig, BwLimitedRouting, ConnPair, Pair, Rough, Routing};
use crate::{
    Dir, Duration, Instant, PathId, Side::*, StreamId, TransportConfig, VarInt,
    congestion::Bbr3Config,
};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A server that sends to a client over one road.
struct Transfer {
    pair: ConnPair,
    stream: Option<StreamId>,
    begun: Instant,
}

impl Transfer {
    fn new(kbps: u64, one_way: Duration, queue: Duration, rough: Rough) -> Self {
        Self::with_window(kbps, one_way, queue, rough, 32 << 20)
    }

    /// A server that keeps at most `window` bytes until they are acknowledged.
    fn with_window(
        kbps: u64,
        one_way: Duration,
        queue: Duration,
        rough: Rough,
        window: u64,
    ) -> Self {
        let mut bbr = Bbr3Config::default();
        bbr.probe_rng_seed([7; 16]);
        let mut cfg = TransportConfig::default();
        cfg.congestion_controller_factory(Arc::new(bbr));
        cfg.stream_receive_window(VarInt::from_u32(8 << 20));
        cfg.receive_window(VarInt::from_u32(32 << 20));
        cfg.send_window(window);
        cfg.datagram_receive_buffer_size(Some(4 << 20));
        cfg.datagram_send_buffer_size(4 << 20);
        let road = BwLimitedRouting::new(
            Pair::CLIENT_ADDR,
            Pair::SERVER_ADDR,
            Instant::now(),
            BwLimitConfig {
                bytes_per_second: kbps * 125,
                buffer_size: (kbps * 125 * queue.as_millis() as u64 / 1000) as u32,
                latency: one_way,
            },
        );
        // Every run of a test is the same.
        cfg.deterministic_packet_numbers(true);
        let mut pair = ConnPair::builder().with_transport_cfg(cfg);
        for (endpoint, seed) in [
            (&mut pair.server_endpoint_cfg, 1),
            (&mut pair.client_endpoint_cfg, 2),
        ] {
            endpoint.rng_seed(Some([(seed + 2 * rough.seed) as u8; 32]));
        }
        let pair = pair.with_routes(road.with_rough(rough)).connect();
        Self {
            begun: pair.time,
            pair,
            stream: None,
        }
    }

    fn road(&mut self) -> &mut BwLimitedRouting {
        match &mut self.pair.routes {
            Routing::BwLimited(road) => road,
            _ => unreachable!(),
        }
    }

    /// Sends as much as the road takes. Returns the kbit/s that arrived and the median and 95th
    /// percentile of the round trips seen every 20 ms.
    fn pour(&mut self, length: Duration) -> (u64, Duration, Duration) {
        let (kbps, rtts) = self.pour_and_look(length);
        (kbps, rtts[rtts.len() / 2], rtts[rtts.len() * 95 / 100])
    }

    /// Like [`Self::pour`], with all the round trips seen, sorted.
    fn pour_and_look(&mut self, length: Duration) -> (u64, Vec<Duration>) {
        let end = self.pair.time + length;
        let stream = match self.stream {
            Some(stream) => stream,
            None => self.pair.streams(Server).open(Dir::Uni).unwrap(),
        };
        self.stream = Some(stream);
        let block = vec![7; 64 * 1024];
        let mut next_look = self.pair.time;
        let (mut got, mut rtts) = (0, Vec::new());
        while self.pair.time < end {
            while self.pair.send_stream(Server, stream).write(&block).is_ok() {}
            self.pair.drive_server();
            self.pair.drive_client();
            if let Ok(mut chunks) = self.pair.recv_stream(Client, stream).read(true) {
                while let Ok(Some(chunk)) = chunks.next(usize::MAX) {
                    got += chunk.bytes.len() as u64;
                }
                let _ = chunks.finalize();
            }
            if self.pair.time >= next_look {
                next_look = self.pair.time + ms(20);
                let stats = self.pair.path_stats(Server, PathId::ZERO).unwrap();
                rtts.push(stats.rtt_sample);
            }
            assert!(self.pair.advance_time(), "the transfer stands still");
        }
        rtts.sort_unstable();
        (got * 8 / length.as_millis() as u64, rtts)
    }

    /// The road carries `low` kbit/s for `length` ms, in every `every` ms of 20 s. Returns the
    /// percentage of what fits through it that arrived, and the round trips seen, sorted.
    fn pour_through_dips(
        &mut self,
        kbps: u64,
        low: u64,
        every: u64,
        length: u64,
    ) -> (u64, Vec<Duration>) {
        const ALL: u64 = 20_000;
        let from = self.pair.time;
        let mut plan = vec![(from, kbps * 125)];
        let mut fits = kbps * ALL;
        for begin in (2_500..ALL).step_by(every as usize) {
            plan.push((from + ms(begin), low * 125));
            plan.push((from + ms(begin + length), kbps * 125));
            fits -= (kbps - low) * length.min(ALL - begin);
        }
        self.road().set_plan(plan, ms(5000));
        let (arrived, rtts) = self.pour_and_look(ms(ALL));
        (arrived * ALL * 100 / fits, rtts)
    }

    /// Sends so many bytes and then, as programs do, that this was all. Returns how long it took
    /// until the other side knew both.
    fn send(&mut self, bytes: usize) -> Duration {
        let begun = self.pair.time;
        let stream = self.pair.streams(Server).open(Dir::Uni).unwrap();
        self.pair
            .send_stream(Server, stream)
            .write(&vec![7; bytes])
            .unwrap();
        self.pair.drive_server();
        self.pair.send_stream(Server, stream).finish().unwrap();
        let (mut got, mut all) = (0, false);
        loop {
            self.pair.drive_server();
            self.pair.drive_client();
            if let Ok(mut chunks) = self.pair.recv_stream(Client, stream).read(true) {
                while let Ok(chunk) = chunks.next(usize::MAX) {
                    let Some(chunk) = chunk else {
                        all = true;
                        break;
                    };
                    got += chunk.bytes.len();
                }
                let _ = chunks.finalize();
            }
            if all {
                assert_eq!(got, bytes);
                return self.pair.time - begun;
            }
            assert!(self.pair.advance_time(), "the transfer stands still");
        }
    }

    /// The bytes that have left so far.
    fn sent(&mut self) -> u64 {
        let stats = self.pair.path_stats(Server, PathId::ZERO).unwrap();
        stats.udp_tx.bytes
    }

    /// Lets time go by with nothing to send.
    fn idle(&mut self, length: Duration) {
        let end = self.pair.time + length;
        while self.pair.time < end {
            self.pair.drive_server();
            self.pair.drive_client();
            self.step(end);
        }
    }

    /// Goes on to the next thing that happens, or to `end`.
    fn step(&mut self, end: Instant) {
        let wakeups = [
            self.pair.client.next_wakeup(),
            self.pair.server.next_wakeup(),
        ];
        let next = wakeups.into_iter().flatten().min().unwrap_or(end);
        self.pair.time = next.min(end).max(self.pair.time);
    }

    /// Writes several pieces to one stream, `apart` from each other, and returns how long each was
    /// on its way.
    fn send_apart(&mut self, pieces: &[usize], apart: Duration) -> Vec<Duration> {
        let stream = self.pair.streams(Server).open(Dir::Uni).unwrap();
        let start = self.pair.time;
        let (mut sent, mut got, mut took) = (0, 0, Vec::new());
        let ends: Vec<usize> = pieces
            .iter()
            .scan(0, |sum, n| {
                *sum += n;
                Some(*sum)
            })
            .collect();
        while took.len() < pieces.len() {
            while sent < pieces.len() && self.pair.time >= start + apart * sent as u32 {
                self.pair
                    .send_stream(Server, stream)
                    .write(&vec![7; pieces[sent]])
                    .unwrap();
                sent += 1;
            }
            self.pair.drive_server();
            self.pair.drive_client();
            if let Ok(mut chunks) = self.pair.recv_stream(Client, stream).read(true) {
                while let Ok(Some(chunk)) = chunks.next(usize::MAX) {
                    got += chunk.bytes.len();
                }
                let _ = chunks.finalize();
            }
            while took.len() < pieces.len() && got >= ends[took.len()] {
                took.push(self.pair.time - (start + apart * took.len() as u32));
            }
            if took.len() == pieces.len() {
                break;
            }
            if sent < pieces.len() {
                self.step(start + apart * sent as u32);
            } else {
                assert!(self.pair.advance_time(), "the pieces stand still");
            }
        }
        took
    }

    /// What a shared folder asks for: eight answers of 300 bytes twice a second, and a file of
    /// `file` bytes every other second. Returns how long the files and the answers took, sorted.
    fn work(&mut self, length: Duration, file: usize) -> (Vec<Duration>, Vec<Duration>) {
        let start = self.pair.time;
        let (mut files, mut answers) = (Vec::new(), Vec::new());
        let mut under_way: Vec<(StreamId, Instant, usize)> = Vec::new();
        let mut round = 0;
        while round < length.as_millis() as u32 / 500 || !under_way.is_empty() {
            let next = start + ms(500) * round;
            if self.pair.time >= next && self.pair.time < start + length {
                let mut sizes = vec![300; 8];
                if round % 4 == 0 {
                    sizes.push(file);
                }
                for size in sizes {
                    let stream = self.pair.streams(Server).open(Dir::Uni).unwrap();
                    let mut send = self.pair.send_stream(Server, stream);
                    send.write(&vec![7; size]).unwrap();
                    send.finish().unwrap();
                    under_way.push((stream, self.pair.time, size));
                }
                round += 1;
            }
            self.pair.drive_server();
            self.pair.drive_client();
            let now = self.pair.time;
            under_way.retain(|&(stream, begun, size)| {
                let mut recv = self.pair.recv_stream(Client, stream);
                let Ok(mut chunks) = recv.read(true) else {
                    return true;
                };
                let ended = loop {
                    match chunks.next(usize::MAX) {
                        Ok(Some(_)) => {}
                        end => break end.is_ok(),
                    }
                };
                let _ = chunks.finalize();
                if ended {
                    let took = if size == file {
                        &mut files
                    } else {
                        &mut answers
                    };
                    took.push(now - begun);
                }
                !ended
            });
            let next = start + ms(500) * round;
            self.step(if round < length.as_millis() as u32 / 500 {
                next
            } else {
                self.pair.time + ms(500)
            });
        }
        files.sort_unstable();
        answers.sort_unstable();
        (files, answers)
    }

    /// 60 screen pictures a second. Returns the longest time one of them was on its way.
    fn pictures(&mut self, length: Duration, kbps: u64) -> Duration {
        let start = self.pair.time;
        let mut longest = Duration::ZERO;
        for i in 1..=length.as_millis() as u64 * 60 / 1000 {
            let sent = (self.pair.time - self.begun).as_nanos() as u64;
            let mut left = kbps * 125 / 60;
            while left > 0 {
                let part = left.min(1100);
                let mut picture = vec![9; part.max(8) as usize];
                picture[..8].copy_from_slice(&sent.to_be_bytes());
                let picture = Bytes::from(picture);
                self.pair.datagrams(Server).send(picture, true).unwrap();
                left -= part;
            }
            let next = start + Duration::from_micros(i * 16_667);
            loop {
                self.pair.drive_server();
                self.pair.drive_client();
                while let Some(part) = self.pair.datagrams(Client).recv() {
                    let sent = u64::from_be_bytes(part[..8].try_into().unwrap());
                    let sent = self.begun + Duration::from_nanos(sent);
                    longest = longest.max(self.pair.time.saturating_duration_since(sent));
                }
                if !self.pair.advance_time() || self.pair.time >= next {
                    self.pair.time = next;
                    break;
                }
            }
        }
        longest
    }
}

/// Upstream asks a silent road at intervals that double, so it stood unused for half as long again
/// as it had been silent.
#[test]
fn a_road_back_from_a_silence_is_used_soon() {
    let mut transfer = Transfer::new(20_000, ms(40), ms(300), Rough::default());
    transfer.send(1_500_000);
    transfer.pictures(ms(1000), 12_000);
    for silence in [150, 200, 300, 450, 700, 1000, 2000, 4000] {
        transfer.road().set_loss(1000);
        transfer.pictures(ms(silence), 12_000);
        transfer.road().set_loss(0);
        let heard = |transfer: &mut Transfer| {
            let stats = transfer.pair.path_stats(Server, PathId::ZERO).unwrap();
            stats.udp_rx.datagrams
        };
        let (before, back) = (heard(&mut transfer), transfer.pair.time);
        while heard(&mut transfer) == before {
            transfer.pictures(ms(17), 12_000);
        }
        let took = transfer.pair.time - back;
        assert!(
            took < ms(230 + silence / 4),
            "silent for {silence} ms: {took:?}"
        );
        transfer.pictures(ms(1500), 12_000);
    }
}

/// Upstream took every run of lost packets for congestion, forgot its best rate after two round
/// trips and used 45% of this road.
#[test]
fn a_rough_radio_keeps_its_rate() {
    let rough = Rough {
        jitter: ms(25),
        loss: 10,
        run: 4,
        seed: 3,
        ..Rough::default()
    };
    let mut transfer = Transfer::new(40_000, ms(4), ms(150), rough);
    transfer.pour(ms(2000));
    let (kbps, ..) = transfer.pour(ms(6000));
    assert!(kbps > 28_000, "{kbps} kbit/s of 40000");
}

#[test]
fn a_long_lossy_road_keeps_its_rate() {
    let rough = Rough {
        jitter: ms(15),
        loss: 10,
        run: 3,
        seed: 3,
        ..Rough::default()
    };
    let mut transfer = Transfer::new(25_000, ms(40), ms(300), rough);
    transfer.pour(ms(3000));
    let (kbps, ..) = transfer.pour(ms(10_000));
    assert!(kbps > 18_750, "{kbps} kbit/s of 25000");
}

/// What else uses the link waits behind a transfer's queue. Upstream kept 170 ms of it in the
/// queue a twentieth of the time.
#[test]
fn a_transfer_leaves_a_slow_line_responsive() {
    let rough = Rough {
        seed: 3,
        jitter: ms(2),
        ..Rough::default()
    };
    let mut transfer = Transfer::new(4_000, ms(60), ms(1000), rough);
    transfer.pour(ms(3000));
    let (kbps, usual, late) = transfer.pour(ms(12_000));
    assert!(kbps > 3_300, "{kbps} kbit/s of 4000");
    assert!(usual < ms(170), "usual round trip {usual:?} of 120 ms");
    assert!(late < ms(260), "late round trip {late:?} of 120 ms");
}

/// Upstream kept the old rate for two more probes, and with it a second of data in the queue.
#[test]
fn a_line_that_became_slower_is_followed_at_once() {
    let rough = Rough {
        seed: 3,
        jitter: ms(2),
        ..Rough::default()
    };
    let mut transfer = Transfer::new(10_000, ms(40), ms(1000), rough);
    transfer.pour(ms(6000));
    transfer.road().set_rate(1_500 * 125, ms(1000));
    // The queue the old rate built has to drain first.
    transfer.pour(ms(2000));
    let (kbps, usual, _) = transfer.pour(ms(5000));
    assert!(kbps > 1_100, "{kbps} kbit/s of 1500");
    assert!(usual < ms(130), "usual round trip {usual:?} of 80 ms");
}

/// A relay that waits for a lost packet stands still and then delivers everything at once. A radio
/// that is busy for a moment does the same. Taken for a slow road, such a road was left half empty.
#[test]
fn a_road_that_stands_still_for_a_moment_is_used_in_full() {
    for (one_way, low, every, length) in [
        (45, 0, 3200, 700),
        (45, 0, 2000, 300),
        (45, 0, 5000, 1500),
        (60, 0, 1000, 250),
        (45, 60, 3200, 700),
        (45, 60, 5000, 1500),
    ] {
        let rough = Rough {
            seed: 3,
            jitter: ms(2),
            ..Rough::default()
        };
        let mut transfer = Transfer::new(8_000, ms(one_way), ms(5000), rough);
        let (used, rtts) = transfer.pour_through_dips(8_000, low, every, length);
        let what = std::format!("{low} kbit/s for {length} of {every} ms");
        assert!(used >= 88, "{used}% used of a road with {what}");
        let usual = rtts[rtts.len() / 2];
        assert!(usual < ms(3 * one_way), "{usual:?} on a road with {what}");
    }
}

/// A road that became slower for a while is as fast as before soon after, and meanwhile nothing
/// waits on it longer than it has to.
#[test]
fn a_road_that_was_slow_for_a_moment_is_asked_again_soon() {
    for (kbps, one_way, low, every, length, least) in [
        (8_000, 45, 800, 3200, 700, 85),
        (8_000, 45, 800, 5000, 2000, 72),
        (8_000, 45, 2_700, 4000, 2000, 80),
        (30_000, 45, 3_000, 10_000, 8000, 75),
        (20_000, 15, 2_000, 2000, 500, 72),
    ] {
        let rough = Rough {
            seed: 3,
            jitter: ms(2),
            ..Rough::default()
        };
        let mut transfer = Transfer::new(kbps, ms(one_way), ms(5000), rough);
        let (used, rtts) = transfer.pour_through_dips(kbps, low, every, length);
        let what = std::format!("{kbps} and {low} kbit/s for {length} of {every} ms");
        assert!(used >= least, "{used}% used of a road with {what}");
        let usual = rtts[rtts.len() / 2];
        assert!(usual < ms(4 * one_way), "{usual:?} on a road with {what}");
    }
}

/// What a sender had on its way when a road became slower has to wait. Nothing may be added to it,
/// at whatever moment that happens: a queue that is left over looks like a longer road, and on one
/// of those there is room for more.
#[test]
fn a_slower_road_is_never_taken_for_a_longer_one() {
    for (kbps, low, before, after) in [
        (10_000, 1_500, 40, 40),
        (20_000, 3_000, 15, 15),
        (15_000, 2_000, 40, 100),
    ] {
        for step in 0..12 {
            let rough = Rough {
                seed: step,
                jitter: ms(4),
                ..Rough::default()
            };
            let mut transfer = Transfer::new(kbps, ms(before), ms(5000), rough);
            transfer.pour(ms(2_000 + 97 * step));
            transfer.road().set_rate(low * 125, ms(5000));
            transfer.road().set_latency(ms(after));
            // Two windows at the new rate.
            transfer.pour(ms(4 * 2 * before * kbps / low + 1000));
            let (used, rtts) = transfer.pour_and_look(ms(5000));
            let longest = rtts[rtts.len() - 1];
            assert!(
                longest < ms(6 * after + 100),
                "{longest:?} at {low} kbit/s, step {step}"
            );
            assert!(used > low * 75 / 100, "{used} kbit/s of {low}, step {step}");
        }
    }
}

/// Between two looks for more, a transfer sent a little more than the road takes, and by the next
/// look a fifth of a round trip waited in front of everything else.
#[test]
fn a_transfer_leaves_nothing_waiting_between_probes() {
    let rough = Rough {
        seed: 3,
        jitter: ms(2),
        ..Rough::default()
    };
    let mut transfer = Transfer::new(8_000, ms(45), ms(3000), rough.clone());
    transfer.pour(ms(3000));
    let (kbps, usual, _) = transfer.pour(ms(12_000));
    assert!(kbps > 7_400, "{kbps} kbit/s of 8000");
    assert!(usual < ms(102), "usual round trip {usual:?} of 90 ms");

    let mut transfer = Transfer::new(100_000, ms(10), ms(3000), rough);
    transfer.pour(ms(3000));
    let (kbps, usual, _) = transfer.pour(ms(5000));
    assert!(kbps > 92_000, "{kbps} kbit/s of 100000");
    assert!(usual < ms(27), "usual round trip {usual:?} of 20 ms");
}

/// A link that moves from the LAN to a far road. Upstream took the longer round trip for a queue
/// and used 2% of the road.
#[test]
fn a_road_that_became_longer_keeps_its_rate() {
    let rough = Rough {
        seed: 3,
        jitter: ms(2),
        ..Rough::default()
    };
    let mut transfer = Transfer::new(30_000, ms(1), ms(300), rough);
    transfer.pour(ms(4000));
    transfer.road().set_latency(ms(90));
    transfer.pour(ms(2000));
    let (kbps, usual, _) = transfer.pour(ms(5000));
    assert!(kbps > 24_000, "{kbps} kbit/s of 30000");
    assert!(usual < ms(230), "usual round trip {usual:?} of 180 ms");
}

/// Upstream added every byte acknowledged since the first burst to the window: 3.8 MB after five
/// seconds, on a road that holds 100 KB.
#[test]
fn bursts_do_not_open_the_window() {
    let mut transfer = Transfer::new(40_000, ms(10), ms(300), Rough::default());
    transfer.pictures(ms(5000), 6_000);
    let window = transfer.pair.path_stats(Server, PathId::ZERO).unwrap().cwnd;
    assert!(window < 600 * 1024, "window {window}");
}

/// Upstream let out half of what the road carries for a fifth of a second, every five seconds, to
/// see how long the road is.
#[test]
fn a_screen_never_waits_for_the_round_trip_check() {
    let rough = Rough {
        seed: 3,
        jitter: ms(5),
        ..Rough::default()
    };
    let mut transfer = Transfer::new(25_000, ms(40), ms(300), rough.clone());
    transfer.pictures(ms(7000), 20_000);
    let longest = transfer.pictures(ms(13_000), 20_000);
    assert!(longest < ms(80), "a picture took {longest:?}");

    // Nor one that never uses all of its road.
    for kbps in [2_000, 5_000, 10_000] {
        let mut transfer = Transfer::new(40_000, ms(40), ms(300), rough.clone());
        transfer.pictures(ms(4500), kbps / 2);
        let longest = transfer.pictures(ms(10_000), kbps);
        assert!(longest < ms(80), "a picture took {longest:?}");
    }
}

/// Upstream looks for more every two to three seconds, whether there is anything to send or not. A
/// transfer that begins on a quiet link waited for the next look.
#[test]
fn a_transfer_after_a_quiet_time_finds_a_faster_road_at_once() {
    // It may begin at any moment between two looks, and in the middle of one.
    for seed in 1..=16 {
        let rough = Rough {
            seed,
            jitter: ms(2),
            ..Rough::default()
        };
        let mut transfer = Transfer::new(4_000, ms(40), ms(600), rough);
        transfer.send(1_000_000);
        transfer.pictures(ms(3000), 1_200);
        transfer.road().set_rate(24_000 * 125, ms(300));
        transfer.pictures(ms(2000 + 170 * seed), 1_200);
        let took = transfer.send(3_000_000);
        assert!(took < ms(2000), "3 MB took {took:?} with seed {seed}");
    }
}

/// The estimate used to stay at the 10 Mbit/s of before for as long as the screen lasted, and the
/// window with it: up to a second of old pictures waited on the slow line.
#[test]
fn a_screen_notices_a_line_that_became_slower() {
    for seed in 1..=5 {
        let rough = Rough {
            seed,
            jitter: ms(3),
            ..Rough::default()
        };
        let mut transfer = Transfer::new(10_000, ms(40), ms(800), rough);
        transfer.send(1_500_000);
        transfer.pictures(ms(2000), 7_500);
        transfer.road().set_rate(1_500 * 125, ms(800));
        transfer.pictures(ms(400), 7_500);
        let stats = transfer.pair.path_stats(Server, PathId::ZERO).unwrap();
        let mbit = stats.bandwidth_estimate.unwrap() as f64 / 1e6;
        assert!((1.0..2.0).contains(&mbit), "seed {seed}: {mbit:.2} Mbit/s");
    }
}

/// How long the messages took, sorted, on a road that loses packets and is known to.
fn small_messages(loss: u32, run: u32, seed: u64, one_stream: bool) -> (Transfer, Vec<Duration>) {
    let rough = Rough {
        loss,
        run,
        seed,
        jitter: ms(3),
        ..Rough::default()
    };
    let mut transfer = Transfer::new(20_000, ms(40), ms(300), rough);
    transfer.send(400_000);
    transfer.idle(ms(500));
    let mut took = if one_stream {
        transfer.send_apart(&[300; 400], ms(70))
    } else {
        (0..400)
            .map(|_| {
                let took = transfer.send(300);
                transfer.idle(ms(70));
                took
            })
            .collect()
    };
    took.sort_unstable();
    (transfer, took)
}

/// A click, a small request or its answer that was lost used to wait for the timeout, or for three
/// later packets to be acknowledged: a round trip and more, every time the road lost one.
#[test]
fn small_messages_pass_a_road_that_loses_packets() {
    for (loss, run) in [(30, 1), (30, 2), (80, 1)] {
        for one_stream in [false, true] {
            let mut late = 0;
            for seed in 1..=5 {
                let (_, took) = small_messages(loss, run, seed, one_stream);
                late += took.iter().filter(|took| **took > ms(70)).count();
            }
            // Of 2,000. Without the second time it was up to 120, and 320 where more is lost.
            assert!(
                late <= if loss > 50 { 40 } else { 10 },
                "{late} late at {loss} lost of a thousand in runs of {run}, one stream: {one_stream}"
            );
        }
    }
}

/// Nothing goes twice on a road that loses nothing.
#[test]
fn a_clean_road_carries_every_message_once() {
    let (mut transfer, _) = small_messages(0, 1, 1, false);
    let stats = transfer.pair.path_stats(Server, PathId::ZERO).unwrap();
    assert_eq!(stats.lost_packets, 0);
    let before = transfer.pair.conn_mut(Server).stats().frame_tx.stream;
    for _ in 0..50 {
        transfer.send(300);
        transfer.idle(ms(70));
    }
    // What was said, and that it was all.
    let frames = transfer.pair.conn_mut(Server).stats().frame_tx.stream - before;
    assert_eq!(frames, 100);
}

/// What goes twice takes at most a sixteenth of a road that loses packets, however much there is to
/// say.
#[test]
fn what_goes_twice_leaves_a_thin_line_alone() {
    let rough = Rough {
        loss: 30,
        run: 1,
        seed: 5,
        ..Rough::default()
    };
    let mut transfer = Transfer::new(1_000, ms(40), ms(300), rough);
    transfer.send(200_000);
    transfer.idle(ms(500));
    let before = transfer.sent();
    let length = ms(20_000);
    let end = transfer.pair.time + length;
    let mut said = 0;
    while transfer.pair.time < end {
        transfer.send(1000);
        said += 1000;
    }
    let sent = transfer.sent() - before;
    let share = 1_000 * 125 * 20 / 16;
    assert!(
        said > 3 * share / 2 && sent < said * 11 / 10 + share * 3 / 2,
        "{sent} bytes sent to say {said}, a sixteenth of the road is {share}"
    );
}

/// One of the streams of [`what_goes_twice_arrives_once_and_whole`].
struct Talk {
    id: StreamId,
    said: usize,
    got: usize,
    /// The server finished it or cut it off.
    over: bool,
    /// The client has seen its end.
    ended: bool,
}

impl Talk {
    fn new(id: StreamId) -> Self {
        Self {
            id,
            said: 0,
            got: 0,
            over: false,
            ended: false,
        }
    }

    /// Says so many bytes, each of which tells its place.
    fn say(&mut self, transfer: &mut Transfer, bytes: usize) {
        let data: Vec<u8> = (self.said..self.said + bytes)
            .map(|at| (at % 251) as u8)
            .collect();
        let mut stream = transfer.pair.send_stream(Server, self.id);
        self.said += stream.write(&data).unwrap_or(0);
    }

    fn listen(&mut self, transfer: &mut Transfer) {
        let mut stream = transfer.pair.recv_stream(Client, self.id);
        let Ok(mut chunks) = stream.read(true) else {
            return;
        };
        while let Ok(chunk) = chunks.next(usize::MAX) {
            let Some(chunk) = chunk else {
                self.ended = true;
                break;
            };
            for byte in chunk.bytes {
                assert_eq!(byte, (self.got % 251) as u8, "at {}", self.got);
                self.got += 1;
            }
        }
        let _ = chunks.finalize();
    }
}

/// Many streams at once on a road that loses a tenth, with pauses in which what they said goes
/// twice, and some that are cut off. All of the others arrives, in order, and nothing of what was
/// said stays in the sender's window for good.
#[test]
fn what_goes_twice_arrives_once_and_whole() {
    for seed in 0..20 {
        let rough = Rough {
            loss: 100,
            run: 1 + seed as u32 % 3,
            seed,
            jitter: ms(seed % 5),
            ..Rough::default()
        };
        let mut transfer = Transfer::with_window(8_000, ms(20), ms(200), rough, 48 << 10);
        let mut rng = StdRng::seed_from_u64(seed);
        let mut talks: Vec<Talk> = Vec::new();
        let mut cut = Vec::new();
        for _ in 0..400 {
            let live: Vec<usize> = (0..talks.len()).filter(|i| !talks[*i].over).collect();
            let what = rng.random_range(0..100);
            if live.len() < 2 || what < 15 && live.len() < 12 {
                let id = transfer.pair.streams(Server).open(Dir::Uni);
                talks.extend(id.map(Talk::new));
            } else {
                let talk = &mut talks[live[rng.random_range(0..live.len())]];
                match what {
                    15..80 => talk.say(&mut transfer, rng.random_range(1..6_000)),
                    80..95 => {
                        let mut stream = transfer.pair.send_stream(Server, talk.id);
                        stream.finish().unwrap();
                        talk.over = true;
                    }
                    95..98 => {
                        let mut stream = transfer.pair.send_stream(Server, talk.id);
                        stream.reset(VarInt::from_u32(1)).unwrap();
                        talk.over = true;
                        cut.push(talk.id);
                    }
                    _ => {}
                }
            }
            transfer.idle(ms(rng.random_range(0..40)));
            for talk in talks.iter_mut().filter(|talk| !talk.ended) {
                talk.listen(&mut transfer);
            }
        }
        for talk in talks.iter_mut().filter(|talk| !talk.over) {
            let mut stream = transfer.pair.send_stream(Server, talk.id);
            stream.finish().unwrap();
        }
        transfer.idle(ms(5_000));
        for talk in talks.iter_mut().filter(|talk| !cut.contains(&talk.id)) {
            talk.listen(&mut transfer);
            assert!(talk.ended, "seed {seed}: {} of {}", talk.got, talk.said);
            assert_eq!(talk.got, talk.said, "seed {seed}");
        }
        // The whole window is free again.
        let id = transfer.pair.streams(Server).open(Dir::Uni).unwrap();
        let written = transfer.pair.send_stream(Server, id).write(&[0; 64 << 10]);
        assert_eq!(written, Ok(48 << 10), "seed {seed}");
    }
}

/// Both sides send as much as the road takes. Returns the kbit/s that arrived at each.
fn pour_both_ways(kbps: u64, one_way: Duration, length: Duration) -> [u64; 2] {
    let mut transfer = Transfer::new(kbps, one_way, ms(200), Rough::default());
    let pair = &mut transfer.pair;
    let end = pair.time + length;
    let block = vec![7; 64 * 1024];
    let streams = [Client, Server].map(|side| pair.streams(side).open(Dir::Uni).unwrap());
    let mut got = [0, 0];
    while pair.time < end {
        for (side, stream) in [Client, Server].into_iter().zip(streams) {
            while pair.send_stream(side, stream).write(&block).is_ok() {}
        }
        pair.drive_server();
        pair.drive_client();
        for (i, (side, stream)) in [(Client, streams[1]), (Server, streams[0])]
            .into_iter()
            .enumerate()
        {
            if let Ok(mut chunks) = pair.recv_stream(side, stream).read(true) {
                while let Ok(Some(chunk)) = chunks.next(usize::MAX) {
                    got[i] += chunk.bytes.len() as u64;
                }
                let _ = chunks.finalize();
            }
        }
        assert!(pair.advance_time(), "the transfers stand still");
    }
    got.map(|bytes| bytes * 8 / length.as_millis() as u64)
}

#[test]
fn transfers_both_ways_do_not_hold_each_other_up() {
    for (kbps, one_way, secs) in [
        (4_000, ms(90), 1),
        (20_000, ms(40), 1),
        (50_000, ms(100), 5),
    ] {
        let length = Duration::from_secs(secs);
        let mut alone = Transfer::new(kbps, one_way, ms(200), Rough::default());
        let (alone, _, _) = alone.pour(length);
        let both = pour_both_ways(kbps, one_way, length);
        assert!(
            both.iter().all(|got| got * 3 >= alone * 2),
            "{kbps} kbit/s, {one_way:?}: {both:?} at once, {alone} alone"
        );
    }
}

/// A relay runs over TCP: a packet it loses comes a quarter of a second later, and everything
/// behind it comes with it.
fn relay(kbps: u64, one_way: u64, late: u32, seed: u64) -> Transfer {
    let rough = Rough {
        seed,
        loss: late,
        again: ms(250),
        jitter: ms(3),
        ..Rough::default()
    };
    Transfer::new(kbps, ms(one_way), ms(60_000), rough)
}

/// Such a stop says nothing about what the relay carries. A speed control that took it for a slower
/// road used 6 Mbit/s of 20.
#[test]
fn a_relay_that_waits_for_lost_packets_keeps_its_rate() {
    for (kbps, late, least) in [
        (20_000, 10, 14_000),
        (20_000, 20, 13_000),
        (20_000, 30, 10_000),
        (4_000, 10, 3_300),
        (4_000, 20, 3_200),
        (4_000, 30, 3_100),
    ] {
        let used: u64 = (1..=4)
            .map(|seed| relay(kbps, 90, late, seed).pour(ms(30_000)).0 / 4)
            .sum();
        assert!(
            used >= least,
            "{used} kbit/s of {kbps}, {late} of 1000 late"
        );
    }
}

/// A relay that is suddenly crowded carries a tenth of what it did and less, for minutes. A
/// transfer holds up everything else for as long as its data waits there.
#[test]
fn a_transfer_leaves_a_crowded_relay_responsive() {
    for low in [200, 500, 1_000] {
        let mut answers = Vec::new();
        for seed in 1..=6 {
            let mut transfer = relay(10_000, 90, 40, seed);
            transfer.work(ms(3_000), 3_000);
            transfer.road().set_rate(low * 125, ms(60_000));
            // A long transfer, and questions meanwhile.
            let big = transfer.pair.streams(Server).open(Dir::Uni).unwrap();
            for _ in 0..10 {
                while transfer
                    .pair
                    .send_stream(Server, big)
                    .write(&[7; 64 * 1024])
                    .is_ok()
                {}
                answers.extend(transfer.work(ms(2_000), 3_001).1);
            }
        }
        answers.sort_unstable();
        let (usual, late) = (answers[answers.len() / 2], answers[answers.len() * 9 / 10]);
        assert!(
            usual < ms(500) && late < ms(1_100),
            "answers on a relay that carries {low} kbit/s: usually {usual:?}, one in ten {late:?}"
        );
    }
}

/// A relay keeps 512 packets for a device and loses what comes on top. Upstream sent a file after a
/// pause as one burst, and lost up to a third of it there. What is small leaves at once all the
/// same.
#[test]
fn a_file_after_a_pause_does_not_overflow_a_relay() {
    for (kbps, most) in [(15_000, ms(1_350)), (30_000, ms(800)), (60_000, ms(700))] {
        let rough = Rough {
            seed: 3,
            jitter: ms(1),
            ..Rough::default()
        };
        let keeps = Duration::from_secs_f64((512 * 1_250) as f64 / (kbps * 125) as f64);
        let mut transfer = Transfer::new(kbps, ms(140), keeps, rough);
        // The first one finds out what the relay carries.
        transfer.send(2 << 20);
        for _ in 0..7 {
            transfer.pictures(ms(10_000), 60);
            let took = transfer.send(2 << 20);
            assert!(took < most, "2 MB at {kbps} kbit/s took {took:?}");
        }
        let stats = transfer.pair.path_stats(Server, PathId::ZERO).unwrap();
        assert_eq!(stats.lost_packets, 0, "lost at {kbps} kbit/s");
        transfer.pictures(ms(10_000), 60);
        let took = transfer.send(100_000);
        assert!(took < ms(200), "100 KB at {kbps} kbit/s took {took:?}");
    }
}
