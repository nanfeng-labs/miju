use std::task::{Context, Poll};

use futures_core::{Stream, ready};
use futures_util::StreamExt;

use crate::backend::ext::poll_strategy::{PollSnapshot, PollStrategy};

/// A polling strategy that uses a provided stream
///
/// Every item the stream yields wakes the worker. After consuming an item, the
/// strategy polls the stream once more so the next item also wakes the worker;
/// if that item is already available, it requests another poll instead of
/// draining the stream in a loop.
#[derive(Debug, Clone)]
pub struct StreamStrategy<S> {
    stm: S,
    done: bool,
}

impl<S> StreamStrategy<S>
where
    S: Stream + Unpin + Send + 'static,
{
    /// Create a new StreamStrategy from a stream
    pub fn new(stm: S) -> Self {
        Self { stm, done: false }
    }
}

impl<S: Stream + Unpin> StreamStrategy<S> {
    fn poll_item(&mut self, cx: &mut Context<'_>) -> Poll<Option<()>> {
        if self.done {
            return Poll::Ready(None);
        }
        trace!("StreamStrategy: poll start");
        self.stm.poll_next_unpin(cx).map(|s| {
            self.done = s.is_none();
            trace!(ready = s.is_some(), "StreamStrategy: poll complete");
            s.map(|_| ())
        })
    }
}

impl<S: Stream + Unpin> PollStrategy for StreamStrategy<S> {
    fn poll_drive(&mut self, cx: &mut Context<'_>, _: &PollSnapshot) -> Poll<Option<()>> {
        if ready!(self.poll_item(cx)).is_none() {
            return Poll::Ready(None);
        }
        // PollWith does not drive again after Ready, so register for the next item
        // now. An item that is already queued asks for another poll instead.
        if self.poll_item(cx) == Poll::Ready(Some(())) {
            cx.waker().wake_by_ref();
        }
        Poll::Ready(Some(()))
    }
}
