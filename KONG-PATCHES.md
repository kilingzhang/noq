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
   `data_passes_a_silent_path`, `steady_sending_notices_a_silent_path` and
   `probe_carries_the_lost_data`). iroh marks one path available and the
   others backup, and moves that mark seconds after a road died. Upstream
   sent nothing over a backup until then, and what was in flight waited until
   the dead path was abandoned: with a working road beside it, every request
   stalled for up to 6.4 s. Now, from the first probe timeout of the available
   path until its next acknowledgement, a backup path that answers carries the
   data, and it takes along what is in flight: the first 16 KiB of each stream
   after one timeout, everything after two. The available path keeps its
   probes, so it has the data back as soon as it answers. Four changes make
   this work:
   - The probe timeout counts from the first packet without an answer, not
     from the last one sent. A sender that never paused for a whole timeout
     put it off without end.
   - The other side acknowledges data from a backup path on that path, and
     sends its own data there until it hears from its available path. Its
     acknowledgements used to go down the dead road, so the working one looked
     dead as well.
   - A path opened as a backup says so to the peer, which the point above
     needs. Upstream announced only later changes. The peer's application
     still hears of the path before it hears of its status.
   - A probe on the path for data carries the oldest data in flight instead of
     a ping, so a lost last packet arrives one round trip sooner on a link
     with one road, too.

   A device without the patch works with one that has it; both need it for the
   whole effect.
