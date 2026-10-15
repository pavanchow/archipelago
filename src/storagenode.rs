//! A storage node: a content-addressed local store plus a message handler.
//!
//! Durability model: the store is a write-ahead log over a volatile page cache.
//! A write lands in the cache immediately but is durable only once it has been
//! fsynced, which moves its log record from the un-synced tail to the durable
//! log. A crash discards the page cache and every un-synced record; recovery
//! replays the durable log in order to rebuild the cache. So a crash loses
//! exactly the writes that were never fsynced, and nothing else.

use crate::hash::{sha256, Hash};
use crate::message::{Message, NodeId};
use std::collections::BTreeMap;

/// One durable intent in the write-ahead log.
enum WalRecord {
    Put(Hash, Vec<u8>),
    Drop(Hash),
}

/// A content-addressed store with write-ahead-log durability.
struct PersistentStore {
    // Page cache: readable, volatile, lost on crash.
    mem: BTreeMap<Hash, Vec<u8>>,
    // Durable log: survives a crash and is replayed on recovery.
    log: Vec<WalRecord>,
    // Appended but not yet fsynced; lost on crash.
    unsynced: Vec<WalRecord>,
    // Fault knob: skip this many upcoming fsyncs (writes stay un-durable).
    skip_fsync: u32,
}

impl PersistentStore {
    fn new() -> Self {
        PersistentStore {
            mem: BTreeMap::new(),
            log: Vec::new(),
            unsynced: Vec::new(),
            skip_fsync: 0,
        }
    }

    fn put(&mut self, id: Hash, data: Vec<u8>) {
        self.mem.insert(id, data.clone());
        self.unsynced.push(WalRecord::Put(id, data));
    }

    fn remove(&mut self, id: Hash) {
        self.mem.remove(&id);
        self.unsynced.push(WalRecord::Drop(id));
    }

    /// Flush the un-synced tail to the durable log, unless a fault swallows it.
    fn fsync(&mut self) {
        if self.skip_fsync > 0 {
            self.skip_fsync -= 1;
            self.unsynced.clear();
            return;
        }
        self.log.append(&mut self.unsynced);
    }

    /// Lose volatile state: the page cache and everything not yet fsynced.
    fn crash(&mut self) {
        self.mem.clear();
        self.unsynced.clear();
    }

    /// Rebuild the page cache by replaying the durable log in order.
    fn recover(&mut self) {
        self.mem.clear();
        for rec in &self.log {
            match rec {
                WalRecord::Put(id, data) => {
                    self.mem.insert(*id, data.clone());
                }
                WalRecord::Drop(id) => {
                    self.mem.remove(id);
                }
            }
        }
    }
}

/// A single storage node identified by index.
pub struct StorageNode {
    /// Node index within the cluster.
    pub idx: u32,
    store: PersistentStore,
}

impl StorageNode {
    /// Create an empty storage node.
    pub fn new(idx: u32) -> Self {
        StorageNode {
            idx,
            store: PersistentStore::new(),
        }
    }

    /// Whether this node holds a chunk.
    pub fn has(&self, id: &Hash) -> bool {
        self.store.mem.contains_key(id)
    }

    /// Number of distinct chunks held.
    pub fn count(&self) -> usize {
        self.store.mem.len()
    }

    /// All held chunk ids in sorted order.
    pub fn chunk_ids(&self) -> Vec<Hash> {
        self.store.mem.keys().copied().collect()
    }

    /// Drop the page cache and un-synced writes, as a power loss would.
    pub fn crash(&mut self) {
        self.store.crash();
    }

    /// Replay the durable log to come back from a crash.
    pub fn recover(&mut self) {
        self.store.recover();
    }

    /// Arm a fault that silently drops the next `n` fsyncs, so a following
    /// crash loses writes that the node already acked.
    pub fn fail_next_fsyncs(&mut self, n: u32) {
        self.store.skip_fsync = n;
    }

    /// Store a chunk only if its bytes match its id. Rejecting a mismatch keeps
    /// corrupt bytes from ever entering the store.
    fn put(&mut self, id: Hash, data: Vec<u8>) {
        if sha256(&data) == id {
            self.store.put(id, data);
        }
    }

    /// Handle one message and return the messages to send in response, each as
    /// (from, to, message) with `from` set to this node.
    pub fn handle(&mut self, from: NodeId, msg: Message) -> Vec<(NodeId, NodeId, Message)> {
        let me = NodeId::Storage(self.idx);
        match msg {
            Message::StoreChunk { id, data } => {
                self.put(id, data);
                self.store.fsync();
                if self.has(&id) {
                    vec![(me, from, Message::StoreAck { id })]
                } else {
                    Vec::new()
                }
            }
            Message::FetchChunk { id } => {
                let data = self.store.mem.get(&id).cloned();
                vec![(me, from, Message::ChunkData { id, data })]
            }
            Message::Replicate { id, data } => {
                self.put(id, data);
                self.store.fsync();
                Vec::new()
            }
            Message::ReplicateOrder { id, dest } => {
                if let Some(data) = self.store.mem.get(&id).cloned() {
                    vec![(me, NodeId::Storage(dest), Message::Replicate { id, data })]
                } else {
                    Vec::new()
                }
            }
            Message::DropChunk { id } => {
                self.store.remove(id);
                self.store.fsync();
                Vec::new()
            }
            _ => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_and_fetch() {
        let mut n = StorageNode::new(0);
        let data = vec![1u8, 2, 3];
        let id = sha256(&data);
        n.handle(
            NodeId::Meta(0),
            Message::StoreChunk {
                id,
                data: data.clone(),
            },
        );
        assert!(n.has(&id));
        let out = n.handle(NodeId::Meta(0), Message::FetchChunk { id });
        match &out[0].2 {
            Message::ChunkData { data: Some(d), .. } => assert_eq!(d, &data),
            _ => panic!("expected chunk data"),
        }
    }

    #[test]
    fn fsynced_write_survives_crash() {
        let mut n = StorageNode::new(0);
        let data = vec![4u8, 5, 6];
        let id = sha256(&data);
        n.handle(NodeId::Meta(0), Message::StoreChunk { id, data });
        n.crash();
        assert!(!n.has(&id), "cache is volatile");
        n.recover();
        assert!(n.has(&id), "fsynced write must replay from the log");
    }

    #[test]
    fn unsynced_write_lost_on_crash() {
        let mut n = StorageNode::new(0);
        let data = vec![7u8, 8, 9];
        let id = sha256(&data);
        n.fail_next_fsyncs(1);
        n.handle(NodeId::Meta(0), Message::StoreChunk { id, data });
        assert!(n.has(&id), "ack is sent from the page cache");
        n.crash();
        n.recover();
        assert!(!n.has(&id), "a write that never fsynced must not survive");
    }

    #[test]
    fn drop_survives_crash() {
        let mut n = StorageNode::new(0);
        let data = vec![1u8, 1, 1];
        let id = sha256(&data);
        n.handle(NodeId::Meta(0), Message::StoreChunk { id, data });
        n.handle(NodeId::Meta(0), Message::DropChunk { id });
        n.crash();
        n.recover();
        assert!(!n.has(&id), "a fsynced drop must not resurrect the chunk");
    }
}
