# Kong patches to noq-proto 1.6.0

Branch `kong-1.6` is upstream `noq-proto-v1.6.0` plus the commits above it, one
change at a time. Kong's network crate (`internal/irohp2p/rust` in the Kong
repository) builds against it through `[patch.crates-io]`, with the commit
it uses pinned in `Cargo.toml` and `Cargo.lock`. The list below describes
the patch set the branch carries now; the commits are the history of each
change.

## Keeping it

- **Never move what Kong pins.** Every commit Kong uses is tagged
  `kong-1.6.N`. Do not force-push `kong-1.6` or the older `kong-1.5`, and do
  not delete a tag: Kong releases built on 1.5.0 still pin `kong-1.5`, and an
  old Kong release must still build.
- **Change a patch**: commit on `kong-1.6`, push, tag the new head
  `kong-1.6.<N+1>`, then bump the pin in Kong. Push the fork before the
  Kong commit that pins it.
- **Upgrade to a new upstream release** (`git fetch upstream --tags`): start
  `kong-<new version>` from the new tag and `git cherry-pick noq-proto-v1.6.0..kong-1.6`,
  resolving conflicts patch by patch. A patch upstream has since made
  unnecessary drops out here, and a conflict shows a patch that no longer
  fits. Build and run the mesh gate in Kong, tag `kong-<new version>.1`, then
  bump the pin. The old branch stays as it is.
- **Work on it from Kong**: put a path override in
  `internal/irohp2p/rust/.cargo/config.toml` (ignored by git), see
  `docs/specs/mesh-network.md`, edit the checkout of this repository, and
  push before pinning.

## Patches

1. **Each path's raw RTT sample** (`RttEstimator::sample` in
   `noq-proto/src/connection/paths.rs`, `PathStats::rtt_sample` in
   `noq-proto/src/connection/stats.rs`, filled by `Connection::path_stats`). It is the
   most recent RTT sample less the peer's ack delay, exactly as the smoothed
   RTT takes it. Kong's path selector (`internal/irohp2p/rust/src/path_select.rs`)
   uses the lowest sample of the last 10 s as a path's delay: the smoothed
   RTT of a path that carries only a probe a second keeps late samples for
   many seconds, and acknowledgements that come back over a lossy path run
   late most of the time, so judged by the smoothed RTT the link stayed on a
   lossy road or missed a recovered one.
2. **Only a received packet keeps the connection alive**
   (`Connection::permit_conn_idle_reset` in `noq-proto/src/connection/mod.rs`, used by
   the packet builder in `noq-proto/src/connection/packet_builder.rs`). RFC 9000
   §10.1 restarts the idle timer with the first ack-eliciting packet sent
   since the last one received. Upstream tracked that per path, and every
   new path starts allowed, so each path iroh opened on a dead link (its
   road retries, holepunching) restarted the connection's idle timer: a
   link whose every road had died stayed up for up to 45 s instead of
   10 s. The connection-wide permission is now one flag, set on receive and
   cleared by the first ack-eliciting send on any path; each path's own
   idle timer still restarts per path.
3. **A quiet path keeps its measured capacity**
   (`Bbr3::on_end_acks` in `noq-proto/src/congestion/bbr3/mod.rs`, with the unit test
   `quiet_path_keeps_its_bandwidth`). BBRv3 ignores the delivery rate of
   packets sent while the sender had too little data to fill the path
   (application limited). Upstream cleared that mark once the marked data
   was delivered and set it again only on the next acknowledgement, so on a
   path carrying only a probe a second every other probe went out unmarked,
   its rate of a packet a second became the path's capacity within a few
   seconds, and the first requests after a pause, or several sent together,
   were paced at a few kbit/s and took 10 to 37 round trips. The mark is
   now set again in the same acknowledgement batch while the path is still
   short of data, as the draft's `CheckIfApplicationLimited` does before
   every send.
4. **A late timer does not lower the sending rate**
   (`Pacer::delay_at_rate` in `noq-proto/src/connection/pacing.rs`, with the
   unit tests `late_timers_do_not_lower_the_rate` and
   `a_long_gap_does_not_save_up_a_burst`). The pacer keeps at most 10 ms of
   sending credit, and Windows wakes a sleeping thread in steps of 15.6 ms,
   so a sender there lost credit on every wait. On a fast path the
   acknowledgements that come back wake it often enough. Once a slow spell
   had lowered the rate they no longer did: BBRv3 measured the lost credit as
   the path's capacity, sank to about one datagram per timer step (43 KB/s at
   80 ms on a path that carried 2.5 MB/s) and never left it. Credit earned
   while the pacer itself held data back is now kept, up to 50 ms of it.
5. **A road that does not work gives its path id back**
   (`Connection::confirm_unknown_path_abandoned` in
   `noq-proto/src/connection/mod.rs`, with the unit test
   `failed_paths_do_not_use_up_path_ids`). A connection may have
   `max_concurrent_multipath_paths` paths, and a side allows a new path id
   only when the other one confirms that a path is abandoned. Upstream
   ignores the PATH_ABANDON of a path none of whose packets arrived, so
   every attempt to open a path on a road that is down used up one path id
   of both sides for good. iroh tries each missing road every 5 s, so a
   connection of 16 paths could open none at all after about a minute and a
   half beside a dead road, and each road it lost from then on stayed lost
   until the connection ended. The PATH_ABANDON of an unknown path is now
   answered and gives its id back. Both devices need the patch.
6. **A silent road's data takes another road at once**
   (`Connection::spare_for_silent_paths`, `on_loss_detection_timeout` and
   `on_stream_data_over` in `noq-proto/src/connection/mod.rs`,
   `PacketSpace::requeue_path` and `queue_tail_loss_probe` in
   `noq-proto/src/connection/spaces.rs`, with the tests
   `data_passes_a_silent_path`, `steady_sending_notices_a_silent_path`,
   `a_road_dead_in_one_direction_moves_one_side`,
   `data_passes_over_the_steady_road` and `probe_carries_the_lost_data`).
   iroh marks one path available and the others backup, and moves that mark
   seconds after a road died. Upstream sent nothing over a backup until then,
   and what was in flight waited until the dead path was abandoned: with a
   working road beside it, every request stalled for up to 6.4 s. Now, from the
   first probe timeout of the available path until its next acknowledgement, a
   backup path that answers carries the data, and it takes along what is in
   flight: the first 16 KiB of each stream after each of the first two
   timeouts, everything after the third. The available path keeps its probes,
   so it has the data back as soon as it answers. Six changes make this work:
   - The probe timeout counts from the first packet without an answer, not
     from the last one sent. A sender that never paused for a whole timeout
     put it off without end.
   - The other side acknowledges data from a backup path on that path as well
     as on its usual one. Its acknowledgements used to go down the dead road
     only, so the working one looked dead as well. When the road its peer left
     is also the one it uses, its own data takes another one, too, until it
     hears from it again. The two sides may use different roads, and a peer
     that left its own says nothing about this side's.
   - A path opened as a backup says so to the peer, which the point above
     needs. Upstream announced only later changes. The peer's application
     still hears of the path before it hears of its status.
   - Of several backup paths, the one whose answers are there soonest for
     certain carries the data (`RttEstimator::pto_base`), not the one that is
     quickest on average. A relay that waits for lost TCP packets is quick
     most of the time and seconds late under traffic.
   - A probe on the path for data carries the oldest data in flight instead of
     a ping, so a lost last packet arrives one round trip sooner on a link
     with one road, too.
   - The time between two probes grows by a quarter of the silence so far
     (`probe_interval`, with the test
     `a_road_back_from_a_silence_is_used_soon`). Doubled each time, it left a
     road that had been silent for 300 ms unused for up to 460 ms more.

   Data does not wait on a road its stream has left either
   (`Connection::bring_along`, with the tests
   `data_returns_from_a_crowded_backup`, `data_stays_on_a_longer_backup`,
   `data_leaves_a_crowded_road_with_the_link`,
   `data_stays_on_the_good_road_the_link_left`,
   `what_the_road_the_link_left_delivers_goes_once`,
   `bound_data_stays_on_its_road` and `data_follows_its_stream_to_another_road`).
   It leaves a road when the application chooses another one for the connection
   or binds the stream to one, and a backup road once the available one answers
   again. What was under way there arrived when that road delivered it, and a
   crowded relay takes many seconds for one window. It now goes again on the road
   its stream takes, once an answer from there would have come, or after 9/8 of
   the shortest round trip of the road it is on, whichever is later. It goes as a
   copy (`SentPacket::copied_frames`): the first answer to either counts, and what
   was answered goes no more (`SendBuffer::ack`). What is bound to a road stays
   there.

   A device without the patch works with one that has it; both need it for the
   whole effect.
7. **The speed control fits radios, slow lines and roads that change**
   (`noq-proto/src/congestion/bbr3/mod.rs`, `RttEstimator::update` in
   `noq-proto/src/connection/paths.rs`, `Controller::on_rtt_sample`, with the
   tests in `noq-proto/src/tests/kong_rates.rs`,
   `max_bw_filter_moves_on_once_per_probe` and
   `rtt_leaves_out_the_peers_ack_delay`). In a simulation of the roads between
   Kong's devices, upstream used 45% of a home radio that delays packets by up
   to 25 ms and loses 1% of them, kept a slow line's queue filled for seconds
   after it had become slower, and used 2% of a road that had become longer.
   - *Bursts do not open the window.* `BBRHandleRestartFromIdle` moved the
     start of the interval behind `extra_acked` and kept its bytes, so on a
     road that rests between screen pictures everything ever sent counted as
     arriving at once, and the window grew to megabytes. The bytes start
     again as well, and the allowance is at most 100 ms of the path's rate;
     Linux does both. A path that stands still at times does deliver more at
     once, and gets a second.
   - *A file does not leave as one burst.* The start phase sends 2.77 times what
     the path has carried so far and lasts until three full round trips in a row
     bring no more. On a link that carries requests and a file now and then that
     never happens, and each file left at once. A relay keeps 512 packets for a
     device and loses the rest: of files of 2 MB up to a third. Now 256 packets
     beyond what the path is known to carry leave at once and the rest at its
     rate, unless the last round trip raised that rate by a quarter.
   - *The largest rate lasts two probes.* The filter moved on with every round
     trip between probes, because the phase that marks the end of a probe was
     never left. It moves on once, as in Linux.
   - *Losses are judged against the path.* One lost packet in a round trip
     counted as congestion and lowered the rate to what that round trip
     delivered. Congestion now needs three separate runs of losses in one round
     trip, and 2% more than twice what the path loses between probes.
   - *A probe is short.* It ends with the first round trip that shows its result,
     unless the rate grew by 5%; upstream left three round trips of a quarter
     too much in the queue. One that raised the rate by 10% is followed by the
     next at once, and so is Startup, which jitter ends too early on one
     transfer in three.
   - *A late path is checked.* When every round trip stays far above the usual
     one for 40 ms, or for half of the usual one, the sender's own data waits in
     front of a path that became slower, or the path became longer. While it
     waits, what arrives is what the path carries, and the rate follows that, down
     and up. A path as fast as before only drains, with what it holds kept in
     flight. On a slower one the window falls to half of what it holds, for a
     round trip. If that takes as long as ever, once more with half of the rest:
     only a delay that does not fall with what is in flight is a longer path. A
     queue taken for one opened the window for the old rate, and seconds of data
     went into a slow line. After a line had become slower, a usual round trip
     takes 60 to 660 ms in the next three seconds, before 570 to 1,280.
   - *A path that stands still is not slower.* A relay runs over TCP: a packet it
     loses comes a quarter of a second later, and everything behind it with it.
     When nothing was heard for 100 ms although something was due, and then
     everything arrives at once, the path only stood still: a check that runs is
     forgotten, and for ten seconds round trips have to be late for half a second
     before there is one. Taken for a slower path, a relay of 20 Mbit/s that
     stops for every fiftieth packet was used at 6; now it is at 15.
   - *Far late is a queue, whatever else holds packets up.* More than a second,
     and more than three times the usual round trip, above the usual one is
     checked in the start phase, in ProbeRTT and on a path that stands still at
     times as well. A relay that is crowded all at once kept 26 to 35 s of data.
   - *On a very thin line the smallest window takes longer than the path*, and
     that counts as the usual round trip. Otherwise such a line always looks late.
   - *A path that dips is asked again soon.* A relay on TCP stands still for a
     lost packet, a radio for a neighbour, and both are as fast as before right
     after. A path that became slower is asked at once and then every four round
     trips for ten seconds, by a quarter more, and once that shows an effect in
     steps of 2.8 up to what it carried before. Roads that dip for 0.3 to 8 of 1
     to 10 seconds are used by 78 to 96%, upstream by 81 to 92%, and the usual
     round trip is at most twice what the road takes, where upstream let up to
     1.5 s wait.
   - *Nothing waits between probes.* The largest rate seen is up to a twentieth
     more than the path carries, and in the seconds between two probes the
     difference added up to a round trip. When even the quickest one shows that
     something waits, the pace is 97% of what arrives, but no less than 90% of
     the rate. A transfer at 100 Mbit/s over 20 ms leaves 24 ms for everything
     else, before 37.
   - *The window fits the usual round trip.* On a radio that is twice the
     shortest one, and a window for the shortest held the rate at half of what
     the radio carries in one transfer of thirty.
   - *A sender with a rate of its own notices as well.* A screen sends less than
     the path carries, so none of its rates counted, and the estimate stayed at
     the 10 Mbit/s of before for as long as the screen lasted. Late round trips
     now lead to the same check when at least a quarter more is sent than
     arrives.
   - *No check of the round trip without need.* ProbeRTT halves the window for a
     fifth of a second every five seconds, and a screen stuttered as often. A
     round trip as short as with an empty queue shows the same, so it counts as
     the check.
   - *Room is looked for when it is wanted.* A probe that found nothing to send,
     at its beginning or at its end, says nothing. The next one comes as soon as
     there has been more to send than the path takes for a round trip, not 2 to
     3 seconds later.
   - *The peer's ack delay stays out of the round trip.* A sample that fell
     below the smallest one once that delay was taken off counted with the whole
     delay, 25 ms on a road of 0.7 ms.

   Each side's control works for what it sends, so a device without the patch
   works with one that has it.
8. **On a path that loses packets the end of a message goes twice**
   (`SayAgain` in `noq-proto/src/connection/paths.rs`, `Connection::say_again` in
   `noq-proto/src/connection/mod.rs`, `PacketMap::iter_from_mut`, with the tests
   `small_messages_pass_a_road_that_loses_packets`,
   `a_clean_road_carries_every_message_once`,
   `what_goes_twice_leaves_a_thin_line_alone` and
   `what_goes_twice_arrives_once_and_whole`). A sender learns of a loss from
   the acknowledgements of later packets, or else from a timeout. A click, a
   small request or its answer has no later packets, so each one that was lost
   came a round trip and more too late: at 3% loss and 80 ms every sixteenth
   request. Now stream data that is sent for the first time and lies within the
   last 4,800 bytes of what its stream has to say is queued a second time 20 ms
   later, unless its arrival is known by then. This holds for five minutes after
   a path lost a packet, and takes at most a sixteenth of the path's rate. The
   data moves from the old packet to the new one, as it does when a timeout
   sends it again, and the receiver drops the second copy as it drops any other.
   Only the sender needs the patch.
9. **Acknowledgements pass a full window** (`acks_only` in
   `Connection::poll_transmit_path_space`, `Connection::may_ack`, with the test
   `transfers_both_ways_do_not_hold_each_other_up`). Upstream asks the
   congestion window before it writes a packet, whatever the packet is for.
   With data waiting and the window full, acknowledgements waited until the
   peer's made room, and the peer's waited for the same reason. Two transfers
   in opposite directions held each other up: on 50 Mbit/s and 100 ms each way
   one got 37 Mbit/s and the other 7, now both get about 37 of the 43 that one
   alone gets. A full window now lets a packet of nothing but
   acknowledgements through, which RFC 9002 § 7 leaves out of congestion
   control. The pacer still counts it. A device without the patch works with
   one that has it; each side's patch helps what the other one sends.
