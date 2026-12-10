use std::{num::NonZeroU32, ops::Range, sync::Arc};

use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_partitions::{Partition, Row};
use nanocode_sync::future::join_all;
use nanocode_turnlog::{
    Compaction, Extension, StoredCheckpoint,
    parted::{Append, Entry, PartStore, Rows, Verdict, place},
};

pub struct Shards<S> {
    shards: Box<[Arc<S>]>,
    count: NonZeroU32,
}

pub fn shard_of(part: Partition, shards: usize, count: NonZeroU32) -> usize {
    assert!(part.0 < count.get(), "partition {} of {count}", part.0);
    usize::try_from(u64::from(part.0) * shards as u64 / u64::from(count.get()))
        .expect("a shard index fits usize")
}

pub fn span(shard: usize, shards: usize, count: NonZeroU32) -> Range<u32> {
    assert!(shard < shards, "shard {shard} of {shards}");
    let edge = |shard: usize| {
        let edge = (shard as u64 * u64::from(count.get())).div_ceil(shards as u64);
        u32::try_from(edge).expect("a partition edge fits u32")
    };
    edge(shard)..edge(shard + 1)
}

impl<S: PartStore> Shards<S> {
    pub fn new(shards: Vec<Arc<S>>, count: NonZeroU32) -> Result<Self, String> {
        if shards.is_empty() || shards.len() > count.get() as usize {
            return Err(format!(
                "{} shards for {count} partitions: each shard needs at least one",
                shards.len()
            ));
        }
        Ok(Self {
            shards: shards.into_boxed_slice(),
            count,
        })
    }

    pub fn len(&self) -> usize {
        self.shards.len()
    }

    pub fn shard(&self, part: Partition) -> usize {
        shard_of(part, self.shards.len(), self.count)
    }

    pub fn span(&self, shard: usize) -> Range<u32> {
        span(shard, self.shards.len(), self.count)
    }

    fn of(&self, part: Partition) -> &S {
        &self.shards[self.shard(part)]
    }

    async fn every(
        &self,
        step: impl Fn(&S) -> StoreFuture<'_, Result<(), StoreError>>,
    ) -> Result<(), StoreError> {
        join_all(self.shards.iter().map(|shard| step(shard)))
            .await
            .into_iter()
            .collect()
    }

    async fn renewed(
        &self,
        node: &str,
        held: &[(Partition, u64)],
        ttl_ms: u64,
    ) -> Result<Vec<Partition>, StoreError> {
        let mut split: Vec<Vec<(Partition, u64)>> =
            self.shards.iter().map(|_| Vec::new()).collect();
        for lease in held {
            split[self.shard(lease.0)].push(*lease);
        }
        let answers = join_all(
            self.shards
                .iter()
                .zip(&split)
                .filter(|(_, held)| !held.is_empty())
                .map(|(shard, held)| shard.renew_leases(node, held, ttl_ms)),
        )
        .await;
        let mut landed = Vec::with_capacity(held.len());
        for answer in answers {
            landed.extend(answer?);
        }
        Ok(landed)
    }
}

impl<S: PartStore> PartStore for Shards<S> {
    fn migrate(&self, count: NonZeroU32) -> StoreFuture<'_, Result<(), StoreError>> {
        Box::pin(self.every(move |shard| shard.migrate(count)))
    }

    fn read_capacity(&self) -> u32 {
        self.shards
            .iter()
            .map(|shard| shard.read_capacity())
            .min()
            .unwrap_or(1)
    }

    fn row_bytes_max(&self) -> Option<u64> {
        self.shards
            .iter()
            .filter_map(|shard| shard.row_bytes_max())
            .min()
    }

    fn prepare(&self, count: NonZeroU32) -> StoreFuture<'_, Result<(), StoreError>> {
        Box::pin(self.every(move |shard| shard.prepare(count)))
    }

    fn commit<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        batch: &'a [Append],
    ) -> StoreFuture<'a, Result<Vec<Verdict>, StoreError>> {
        self.of(part).commit(part, epoch, batch)
    }

    fn scan<'a>(
        &'a self,
        part: Partition,
        scope: &'a str,
        from: u64,
        to: u64,
    ) -> StoreFuture<'a, Result<Rows, StoreError>> {
        self.of(part).scan(part, scope, from, to)
    }

    fn load<'a>(
        &'a self,
        part: Partition,
        scope: &'a str,
    ) -> StoreFuture<'a, Result<Rows, StoreError>> {
        self.of(part).load(part, scope)
    }

    fn compact<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        scope: &'a str,
        compaction: Compaction<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.of(part).compact(part, epoch, scope, compaction)
    }

    fn extend<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        scope: &'a str,
        extension: Extension<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.of(part).extend(part, epoch, scope, extension)
    }

    fn commit_compacting<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        batch: &'a [Append],
        compactions: &'a [Option<Compaction<'a>>],
    ) -> Option<StoreFuture<'a, Result<Vec<Verdict>, StoreError>>> {
        self.of(part)
            .commit_compacting(part, epoch, batch, compactions)
    }

    fn follow(
        &self,
        part: Partition,
        after: u64,
        limit: usize,
    ) -> StoreFuture<'_, Result<Vec<Entry>, StoreError>> {
        self.of(part).follow(part, after, limit)
    }

    fn fence(&self, part: Partition) -> StoreFuture<'_, Result<Row<String>, StoreError>> {
        self.of(part).fence(part)
    }

    fn claim_lease<'a>(
        &'a self,
        part: Partition,
        node: &'a str,
        ttl_ms: u64,
        grace_ms: u64,
    ) -> StoreFuture<'a, Result<Option<(u64, u64)>, StoreError>> {
        self.of(part).claim_lease(part, node, ttl_ms, grace_ms)
    }

    fn renew_lease<'a>(
        &'a self,
        part: Partition,
        node: &'a str,
        epoch: u64,
        ttl_ms: u64,
    ) -> StoreFuture<'a, Result<bool, StoreError>> {
        self.of(part).renew_lease(part, node, epoch, ttl_ms)
    }

    fn renew_leases<'a>(
        &'a self,
        node: &'a str,
        held: &'a [(Partition, u64)],
        ttl_ms: u64,
    ) -> StoreFuture<'a, Result<Vec<Partition>, StoreError>> {
        if self.shards.len() == 1 {
            return self.shards[0].renew_leases(node, held, ttl_ms);
        }
        Box::pin(self.renewed(node, held, ttl_ms))
    }

    fn release_lease<'a>(
        &'a self,
        part: Partition,
        node: &'a str,
        epoch: u64,
    ) -> StoreFuture<'a, Result<Option<u64>, StoreError>> {
        self.of(part).release_lease(part, node, epoch)
    }

    fn cursor<'a>(
        &'a self,
        part: Partition,
        reader: &'a str,
        pos: u64,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        self.of(part).cursor(part, reader, pos)
    }

    fn prune<'a>(
        &'a self,
        part: Partition,
        epoch: Option<u64>,
        scope: &'a str,
        before: u64,
    ) -> StoreFuture<'a, Result<u64, StoreError>> {
        self.of(part).prune(part, epoch, scope, before)
    }

    fn checkpoint<'a>(
        &'a self,
        scope: &'a str,
    ) -> Option<StoreFuture<'a, Result<Option<StoredCheckpoint>, StoreError>>> {
        self.of(place(scope, self.count)).checkpoint(scope)
    }

    fn save_checkpoint<'a>(
        &'a self,
        scope: &'a str,
        checkpoint: &'a StoredCheckpoint,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        self.of(place(scope, self.count))
            .save_checkpoint(scope, checkpoint)
    }
}
