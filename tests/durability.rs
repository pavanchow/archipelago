//! Gate 6: write-ahead-log durability and chunk garbage collection.
//!
//! A crash loses exactly the writes that were never fsynced. The storage layer
//! acks a write from its page cache, fsyncs before the ack in the normal path,
//! and replays its durable log on recovery. A fault can open a durability gap
//! (an ack whose bytes never reached the log); after a crash that write is gone
//! and only re-replication from surviving replicas can restore it.
//!
//! Deletes are metadata-only, so chunks orphaned by a delete must be reclaimed
//! by an explicit GC pass, while still-referenced chunks are never touched.

#![allow(
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::doc_markdown,
    clippy::must_use_candidate
)]

use archipelago::{sha256, Cluster, Error, Options};

#[test]
fn acked_write_survives_crash_recover() {
    let mut c = Cluster::new(Options::default(), 7);
    let data = b"durable through a crash".to_vec();
    c.write_file("/keep", &data).unwrap();

    let chunk = sha256(&data);
    for n in c.placement_of(&chunk) {
        c.crash_node(n);
        c.recover_node(n);
    }
    assert_eq!(c.read_file("/keep").unwrap(), data);
}

#[test]
fn unsynced_write_is_lost_on_crash_single_replica() {
    // One replica only, so there is nowhere to heal from. A fsync fault opens a
    // durability gap; the crash that follows must actually lose the bytes,
    // which is the whole point of modelling the WAL.
    let opts = Options {
        replication_factor: 1,
        write_quorum: 1,
        read_quorum: 1,
        ..Options::default()
    };
    let mut c = Cluster::new(opts, 3);
    let data = b"never actually hit the platter".to_vec();
    let chunk = sha256(&data);

    let holder = c.placement_of(&chunk)[0];
    c.fail_fsync(holder, 1);
    // The write is acked from the page cache even though it never synced.
    c.write_file("/gap", &data).unwrap();
    assert_eq!(c.replica_count(&chunk), 1, "cache serves the ack");

    c.crash_node(holder);
    c.recover_node(holder);
    assert_eq!(c.replica_count(&chunk), 0, "un-fsynced write did not survive");

    match c.read_file("/gap") {
        Err(Error::ChunkUnavailable(_)) => {}
        other => panic!("expected the lost chunk to read as unavailable, got {other:?}"),
    }
}

#[test]
fn durability_gap_heals_from_surviving_replicas() {
    // With full replication a single lost-on-one-node write must be healed by
    // re-replication, so the file still reads back.
    let mut c = Cluster::new(Options::default(), 21);
    let data = b"one replica loses it, the rest keep it".to_vec();
    let chunk = sha256(&data);

    let holder = c.placement_of(&chunk)[0];
    c.fail_fsync(holder, 1);
    c.write_file("/heals", &data).unwrap();

    c.crash_node(holder);
    c.recover_node(holder);
    // That node lost its copy, but the others synced theirs.
    assert!(c.replica_count(&chunk) >= 1);

    assert!(c.stabilize(), "re-replication did not converge");
    assert_eq!(c.read_file("/heals").unwrap(), data);
    assert_eq!(c.replica_count(&chunk), Options::default().replication_factor);
}

#[test]
fn crash_between_replica_acks_still_durable() {
    // The crash lands two deliveries into the write, so some replicas have
    // acked and one dies mid-quorum. The surviving durable replicas must still
    // carry the data, and recovery plus re-replication restores full health.
    let mut c = Cluster::new(Options::default(), 5);
    let data = b"crash lands mid-quorum".to_vec();
    let chunk = sha256(&data);

    let target = c.placement_of(&chunk)[0];
    c.crash_storage_after(target, 2);
    let wrote = c.write_file("/midquorum", &data).is_ok();
    assert!(
        !c.scheduled_fault_pending(),
        "the scheduled crash must have fired during the write"
    );

    c.recover_node(target);
    assert!(c.stabilize(), "re-replication must converge after the mid-op crash");
    if wrote {
        assert_eq!(c.read_file("/midquorum").unwrap(), data);
        assert_eq!(c.replica_count(&chunk), Options::default().replication_factor);
    }
}

#[test]
fn gc_reclaims_orphaned_chunks() {
    let mut c = Cluster::new(Options::default(), 42);
    let data = b"soon to be orphaned".to_vec();
    let chunk = sha256(&data);
    c.write_file("/garbage", &data).unwrap();
    assert!(c.stored_chunks().contains(&chunk), "chunk is stored");

    // Delete is metadata-only: the chunk still leaks in storage.
    c.delete("/garbage").unwrap();
    assert!(
        c.stored_chunks().contains(&chunk),
        "delete must not touch storage on its own"
    );

    let reclaimed = c.collect_garbage();
    assert!(reclaimed >= 1, "GC should reclaim the orphan");
    assert!(
        !c.stored_chunks().contains(&chunk),
        "orphaned chunk must be gone after GC"
    );
    // GC drops are durable: the chunk does not come back after a crash cycle.
    for n in 0..Options::default().node_count {
        c.crash_node(n);
        c.recover_node(n);
    }
    assert!(!c.stored_chunks().contains(&chunk));
}

#[test]
fn gc_keeps_chunks_shared_by_a_live_file() {
    // Identical content in two files shares one content-addressed chunk.
    // Deleting one file must not GC a chunk the other still references.
    let mut c = Cluster::new(Options::default(), 99);
    let data = b"shared identical bytes".to_vec();
    let chunk = sha256(&data);
    c.write_file("/a", &data).unwrap();
    c.write_file("/b", &data).unwrap();

    c.delete("/a").unwrap();
    let reclaimed = c.collect_garbage();
    assert_eq!(reclaimed, 0, "chunk still referenced by /b");
    assert!(c.stored_chunks().contains(&chunk));
    assert_eq!(c.read_file("/b").unwrap(), data);

    // Now the last referent goes away and the chunk becomes collectable.
    c.delete("/b").unwrap();
    assert!(c.collect_garbage() >= 1);
    assert!(!c.stored_chunks().contains(&chunk));
}
