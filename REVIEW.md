# Archipelago: staff-level architecture and maturity review

Reviewer frame: distributed-storage org, GFS/Colossus bar. Every claim below is
grounded in the actual source at `file:line`. Read on the happy path and under
the fault model as implemented.

---

## 1. What it actually is (one honest paragraph)

Archipelago is a **single-process, single-threaded, in-memory deterministic
simulation of a distributed file system**, not a running distributed system. The
entire cluster, including the "network," lives in one OS process behind a seeded
priority queue of in-flight messages (`src/lib.rs:6-13`, `src/net.rs:1-4`). There
are no threads, no sockets, no async runtime, and no filesystem I/O anywhere in
the crate (verified: `grep -E "thread::spawn|tokio|async|TcpStream|std::fs|fsync"`
over `src/` and `tests/` returns nothing). A single serial coordinator
(`NodeId::Client`) issues messages and then pumps the network to quiescence
between every public API call (`src/client.rs:3-4`, `src/cluster.rs:128`), so no
two operations are ever in flight at once. Within that model it does provide
real, correctly-reasoned mechanisms: content-addressed chunking with SHA-256,
rendezvous-hash placement, R=3 replication with a write_quorum=2 / read_quorum=1
story, optional Reed-Solomon erasure coding, and a primary-backup metadata op-log
that commits only on a metadata quorum. The honest headline: **the hard parts of
a DFS that this models correctly are chunk durability-under-loss and quorum
commit; the hard parts it does not model at all are real durability (crash/power
loss), real concurrency, and consensus/leader-election under partition.** The
"distributed" guarantee it genuinely demonstrates is "a file survives the loss of
up to R-1 replicas or up to m shards, and metadata survives the loss of up to a
sub-quorum of metadata nodes, with reads never returning wrong bytes" — proven by
a differential fault harness, but only for faults injected *between* serial
operations, never mid-operation, and never on the metadata plane.

---

## 2. Strongest, genuinely impressive things

1. **Deterministic simulation testing with a taint-tracking differential oracle.**
   `tests/fault_differential.rs` runs a random op stream while interleaving crash,
   recover, and partition events bounded to the fault model (fewer than R storage,
   fewer than a meta quorum), tracks "tainted" paths where a client-failed op may
   have committed anyway (`tests/fault_differential.rs:74-88,113-159`), and asserts
   strict byte-for-byte agreement with an in-memory oracle in every quiescent
   window (`:163-188`). This is DST in the FoundationDB/TigerBeetle spirit and is
   far above typical portfolio work. It is the single most credible thing here.

2. **The applied-before-ack invariant on metadata backups.** A backup buffers ops
   and applies strictly in log order, and acks *only* sequences it has actually
   applied, never ones merely buffered (`src/metadata.rs:451-463`, comment at
   `:454-458`). The primary commits only when quorum acks arrive
   (`src/metadata.rs:472-484`). This closes the classic "commit counted on a node
   that holds a gap" bug and shows real understanding of quorum replication, not
   cargo-culting.

3. **A coherent, correctly-argued quorum story.** R=3 / write_quorum=2 /
   read_quorum=1 is justified by the fact that every returned chunk is verified
   against its content hash, so one good copy is *provably* the right bytes
   (`src/options.rs:38-47`). Storage nodes reject any bytes whose SHA-256 does not
   match the claimed id (`src/storagenode.rs:43-49`). Integrity is end-to-end, not
   assumed.

4. **Real Reed-Solomon erasure coding from scratch.** GF(2^8) with primitive
   poly 0x11d, log/antilog tables, a Cauchy (MDS) encoding matrix, and Gaussian
   elimination for decode (`src/erasure.rs:1-18,22-78`). Any k of k+m shards
   reconstruct; corrupt/misplaced shards degrade to missing and are tolerated up
   to m. This is a genuine systems primitive, correctly built with zero deps.

5. **Rendezvous (HRW) placement with the right properties.** `src/placement.rs:26-31`
   plus tests proving minimal movement on node add/remove
   (`src/placement.rs:87-127`). This is the correct placement choice for a DFS and
   it is tested for the property that matters (rebalance churn), not just output.

6. **Engineering hygiene:** zero external dependencies (`Cargo.toml`), from-scratch
   SHA-256 (`src/hash.rs`), varint/codec wire layer (`src/varint.rs`,
   `src/encode.rs`), a 749-line explicit wire protocol (`src/message.rs`), CI that
   builds and tests on stable (`.github/workflows/ci.yml`), and an honest, detailed
   `DESIGN.md`. ~6.6K LOC with this much test code is a good ratio.

---

## 3. Top gaps a staff reviewer would flag

Each is a real limit on the "distributed file system" claim, with location and why.

1. **Durability is simulated by not dropping a HashMap — there is no real
   durability.** A storage node's store is an in-memory `BTreeMap`
   (`src/storagenode.rs:16`); a crash only flips a network "down" flag
   (`src/cluster.rs:196-204`) and the struct is never dropped, so "survives a
   crash" means "we kept the bytes in RAM." There is no disk, no WAL, no fsync
   (grep confirms zero `fsync`/`std::fs`). Metadata is identical: log and namespace
   are in-memory Vec/maps (`src/metadata.rs:113,96-97`). **A real DFS's central
   durability promise — data survives process death and power loss — is entirely
   unmodeled.** This is the biggest honesty gap between the README's "durable" and
   reality.

2. **Leader election and failover are god-mode, not a distributed protocol.** The
   primary is simply the lowest-indexed live metadata node, recomputed on demand
   (`src/cluster.rs:122-124`). Failover (`refresh_meta_roles`,
   `src/cluster.rs:154-193`) performs an *instant in-process snapshot/restore* to
   promote the most-advanced node and catch up backups, and it is called
   synchronously by the harness on `crash_meta`/`recover_meta`/`stabilize`
   (`src/cluster.rs:206,212,239`). There are **no terms/epochs, no leases, no
   fencing tokens, no vote exchange** — none of the machinery that makes election
   safe under partition. This is the part a GFS/Colossus reviewer cares about most,
   and it is replaced by an omniscient global coordinator.

3. **Split-brain / metadata partition is not just unhandled, it is structurally
   impossible to even express.** `partition()` only ever partitions *storage*
   nodes; the client and all metadata nodes are always placed in the same group
   (`src/cluster.rs:219-229`). So the metadata plane is never partitioned, a
   partitioned-but-alive primary never exists, and two sides can never each elect a
   leader. The one genuinely hard distributed-systems failure mode is outside the
   fault model entirely. The DESIGN doc should say this explicitly; today the
   "partition tolerance" claim only covers data nodes.

4. **No concurrency, so no concurrency bugs can be found.** Every API call drives
   messages and then drains the whole network to completion before returning
   (`src/client.rs:3-4`; pump loop via `src/cluster.rs:128`), and there is exactly
   one client identity. Concurrent writers to the same path, read-during-write
   races, interleaved metadata ops, and lost-update conflicts are never exercised.
   "Quorum" here is counted by a serial coordinator, not contended for. A DFS lives
   and dies on concurrent access; none of it is tested.

5. **Faults are injected only between operations, never mid-operation.** In
   `tests/fault_differential.rs:204-256` a crash/partition is set *before* an op
   runs, and the op then runs to completion against a fixed topology. The most
   bug-dense scenario — a crash after some chunk acks but before the manifest
   commits, or a primary dying mid-quorum — is not reachable because the network is
   drained atomically within each op. The net simulator *can* drop in-flight
   messages on crash (`src/net.rs` around line 200), but the differential harness
   never triggers that path mid-op. So the harness is strong on degraded-topology
   steady state, weak on partial-operation failure, which is where real systems
   corrupt.

6. **No garbage collection; deletes and failed writes leak storage forever.**
   `delete` is a metadata-only operation — it removes the manifest but never tells
   storage nodes to drop chunks (`src/client.rs` delete path emits only a metadata
   `Delete`; storage `handle` has no delete message, `src/storagenode.rs:53-81`).
   A write that stores chunks and then fails to commit the manifest leaves orphan
   chunks with no referent. There is no GC pass and no orphan reclamation, so space
   is never recovered. Content-addressed dedup softens but does not fix this.

7. **Unbounded metadata log; snapshot clones the whole thing.** The op-log is a
   `Vec` that only ever grows (`src/metadata.rs:113,418,462,483`) and `snapshot()`
   clones the entire log (`src/metadata.rs:176`), which is also the unit of
   failover state transfer. No compaction/truncation. Fine for tests, fatal for any
   real runtime — memory and failover cost grow unboundedly with op count.

8. **Recovery convergence is also god-mode.** `stabilize()` /`heal()` drive the
   cluster to a quiescent, fully re-replicated state and the tests assert it "must
   converge" (`tests/fault_differential.rs:121`). Real re-replication under
   continuous load, bandwidth limits, and overlapping failures (the thing that
   actually causes data loss in production) is not modeled; convergence is a
   single synchronous call.

Net: **the "distributed" claim holds on the happy path and under a carefully
bounded, between-ops, data-plane-only fault model. It does not hold under the
faults that break real systems: partitioned metadata, mid-operation crashes,
concurrent mutation, and process/power loss.** The DESIGN.md is fairly honest
about being "simpler than full consensus" but undersells that election itself is
non-distributed and that durability is purely in-RAM.

---

## 4. Prioritized improvements (highest leverage first)

### Needed to be credible as a DFS

1. **Make durability real: persist to disk with fsync.** Give storage nodes and
   the metadata log an on-disk representation with explicit `fsync`/`fdatasync`
   and a crash that actually drops in-memory state and reloads from disk on
   recovery (replaces `src/storagenode.rs:16`, `src/metadata.rs:113`). Then add a
   torn-write / lost-unsynced-write fault. Without this, "durable" is marketing.

2. **Replace god-mode election with a real replicated-log consensus on the
   metadata plane** (Raft is the natural fit here). Terms, elections by vote,
   leader leases, and fencing — so that promotion and catch-up happen *over the
   simulated network* (`src/cluster.rs:154-193`) instead of by in-process
   snapshot/restore. This is what turns the project from "models a DFS" into
   "is a DFS."

3. **Partition the metadata plane and test split-brain.** Extend `partition()` to
   isolate metadata nodes and the client (`src/cluster.rs:219-229`), then assert
   that a minority-side primary cannot commit and that no two leaders commit
   conflicting ops. This is the single most important missing test.

4. **Inject faults mid-operation.** Let the harness crash a node or partition the
   network *during* the pump of a single op, not only between ops
   (`tests/fault_differential.rs:204-256`). This exercises the partial-write /
   dangling-manifest / mid-quorum-failover paths where corruption actually lives.

5. **Add garbage collection / orphan reclamation.** A mark-and-sweep that deletes
   chunks no manifest references, plus a storage-side delete message
   (`src/storagenode.rs:53-81`), closing the delete and failed-write leaks.

6. **Bound the metadata log: snapshot + truncate (log compaction).** So memory and
   failover transfer cost stay bounded (`src/metadata.rs:176,418`).

### Nice to have

7. Concurrent/overlapping clients driving the same simulation, to expose
   write-write and read-during-write behavior (requires breaking the
   drain-to-quiescence-per-call model in `src/client.rs`).
8. Streaming/large-file API and backpressure (today the client buffers whole files).
9. Re-replication under sustained load and bandwidth accounting, instead of a
   single synchronous `stabilize()`.
10. A liveness/deadlock check around `op_deadline` (`src/options.rs`), and
    property tests that the deadline is never the thing silently masking a bug.
11. At-rest authn/authz and encryption (out of scope today, but a reviewer will ask).

---

## 5. Single highest-impact change

**Replace the in-process, omniscient metadata failover (`src/cluster.rs:122-124`
and `refresh_meta_roles`, `src/cluster.rs:154-193`) with a real message-driven
consensus log (Raft) on the metadata plane, and then partition that plane in the
fault harness.** Everything genuinely impressive here already exists on the data
plane (quorum commit, placement, erasure, the DST oracle); the one thing standing
between "an excellent simulation that models a DFS" and "a credible distributed
file system" is that leadership and agreement are currently decided by a global
coordinator that cannot be partitioned. Make election and catch-up happen over the
seeded network, then prove under partition that it stays safe. That is the change
that earns the word "distributed" against a GFS/Colossus bar.

---

### Verdict

Portfolio-grade as a **deterministic-simulation systems project** — the DST
harness, the quorum-commit correctness detail, and from-scratch RS/SHA-256/HRW are
genuinely strong and would impress in an interview. **Not yet credible as a
distributed file system** in the production sense: durability is in-RAM only,
there is no consensus, the metadata plane cannot be partitioned, and concurrency
is absent. Pitch it honestly as "deterministic DFS model / DST playground," not as
a working distributed store, and the top three fixes above close most of the gap.
