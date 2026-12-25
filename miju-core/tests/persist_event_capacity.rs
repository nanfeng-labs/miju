//! The event channel accepts any batch size.

#![cfg(feature = "sleep")]

use std::io;

use miju_core::{
    backend::{
        codec::Codec,
        persistence::{Persisted, Persistence, TaskEvent},
    },
    task::Task,
    worker::context::WorkerContext,
};

#[derive(Clone, Debug, Default)]
struct Provider;

impl Persistence for Provider {
    type Compact = u32;
    type Response = u32;
    type Error = io::Error;
    async fn register(&mut self, _: &WorkerContext) -> io::Result<()> {
        Ok(())
    }
    async fn heartbeat(&mut self, _: &WorkerContext) -> io::Result<()> {
        Ok(())
    }
    async fn fetch_next(&mut self, _: &WorkerContext) -> io::Result<Vec<Task<u32>>> {
        Ok(Vec::new())
    }
    async fn reenqueue_abandoned(
        &mut self,
        t: Vec<Task<u32>>,
        _: &WorkerContext,
    ) -> io::Result<u64> {
        Ok(t.len() as u64)
    }
    async fn handle_events(&mut self, _: Vec<TaskEvent<u32>>, _: &WorkerContext) -> io::Result<()> {
        Ok(())
    }
    async fn push_tasks(&mut self, _: Vec<Task<u32>>) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct NumberCodec;

impl Codec<u32> for NumberCodec {
    type Compact = u32;
    type Error = io::Error;
    fn encode(&self, v: &u32) -> io::Result<u32> {
        Ok(*v)
    }
    fn decode(&self, v: &u32) -> io::Result<u32> {
        Ok(*v)
    }
}

#[test]
fn a_batch_size_beyond_the_channel_limit_uses_the_largest_channel() {
    for batch_size in [
        usize::MAX,
        usize::MAX / 4,
        usize::MAX / 8,
        usize::MAX / 16,
        1,
    ] {
        let _ = Persisted::new(Provider).layer(NumberCodec, batch_size);
        let _ = Persisted::new(Provider).shared_layer(NumberCodec, batch_size);
    }
}
