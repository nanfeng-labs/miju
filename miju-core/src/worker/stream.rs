use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures_core::Stream;
use futures_util::FutureExt;
use tower_service::Service;

use crate::{
    backend::Backend,
    error::{BoxDynError, WorkerError},
    worker::{
        CallAllUnordered, call_all::CallAllError, capacity::SharedCapacity, context::WorkerContext,
        event::Event, handle::WorkerHandle,
    },
};

#[pin_project::pin_project]
pub(super) struct WorkerStream<Svc, B>
where
    B: Backend,
    Svc: Service<B::Task>,
{
    phase: WorkerPhase,
    #[pin]
    call_all: CallAllUnordered<Svc, B>,
    // Finalize only after owned futures have dropped their task registrations.
    handle: WorkerHandle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerPhase {
    Start,
    Running,
    ShuttingDown,
    Done,
}

impl<Svc, B> WorkerStream<Svc, B>
where
    Svc: Service<B::Task>,
    B: Backend + Unpin,
{
    pub(super) fn new(
        service: Svc,
        backend: B,
        worker: &WorkerContext,
        capacity: Option<SharedCapacity>,
    ) -> Self {
        let call_all = CallAllUnordered::new(service, backend, worker.clone(), capacity);
        let handle = WorkerHandle::new(worker.clone());
        Self {
            phase: WorkerPhase::Start,
            call_all,
            handle,
        }
    }
}

impl<Svc, B> Stream for WorkerStream<Svc, B>
where
    Svc: Service<B::Task>,
    B: Backend + Unpin,
    Svc::Error: Into<BoxDynError> + Send + 'static,
    Svc::Response: Send + Sync + 'static,
{
    type Item = Result<Event, WorkerError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        trace!("worker phase: {:?}", this.phase);
        loop {
            match this.phase {
                WorkerPhase::Start => {
                    if let Err(error) = this.handle.start() {
                        // This stream never ran, and polling it again cannot start it.
                        *this.phase = WorkerPhase::Done;
                        return Poll::Ready(Some(Err(error)));
                    }
                    debug!("worker started");
                    *this.phase = WorkerPhase::Running;
                    return Poll::Ready(Some(Ok(Event::Start)));
                }

                WorkerPhase::Running => match this.call_all.as_mut().poll_next(cx) {
                    Poll::Ready(Some(res)) => {
                        let event = match res {
                            Ok(Some(res)) => Ok(Event::Success(Box::new(res))),
                            Ok(None) => Ok(Event::Stop),
                            Err(CallAllError::ServiceError(e)) => Ok(Event::Error(Arc::new(e))),
                            Err(CallAllError::PollError(e)) => {
                                Err(WorkerError::BackendError(e.into()))
                            }
                        };

                        return Poll::Ready(Some(event));
                    }
                    Poll::Ready(None) => {
                        if !this.handle.inner.is_stopped() && !this.handle.inner.is_terminated() {
                            this.handle.inner.stop()?;
                        }
                        *this.phase = WorkerPhase::ShuttingDown;
                    }
                    Poll::Pending => return Poll::Pending,
                },

                WorkerPhase::ShuttingDown => match this.handle.poll_unpin(cx) {
                    Poll::Ready(Ok(())) => {
                        debug!("worker shutdown complete");
                        this.handle.inner.kill().unwrap();
                        *this.phase = WorkerPhase::Done;

                        return Poll::Ready(Some(Ok(Event::Exit)));
                    }
                    Poll::Ready(Err(e)) => {
                        *this.phase = WorkerPhase::Done;
                        return Poll::Ready(Some(Err(e)));
                    }
                    Poll::Pending => return Poll::Pending,
                },

                WorkerPhase::Done => return Poll::Ready(None),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{backend::dequeue::VecDequeBackend, task::task_fn::task_fn};
    use futures_util::StreamExt;
    use std::{future::ready, sync::atomic::Ordering, task::Waker};

    #[test]
    fn handle_error_done_phase_still_finalizes_its_started_owner() {
        let worker = WorkerContext::new("handle-error");
        let service = task_fn(|_: u32| ready(()));
        let mut stream = WorkerStream::new(service, VecDequeBackend::new(), &worker, None);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            stream.poll_next_unpin(&mut cx),
            Poll::Ready(Some(Ok(Event::Start)))
        ));
        stream.phase = WorkerPhase::ShuttingDown;
        worker.restart().unwrap();
        worker.is_ready.store(true, Ordering::SeqCst);
        assert!(matches!(
            stream.poll_next_unpin(&mut cx),
            Poll::Ready(Some(Err(WorkerError::StateError(
                crate::error::WorkerStateError::NotStarted
            ))))
        ));
        assert!(matches!(stream.phase, WorkerPhase::Done));
        drop(stream);
        assert!(worker.is_terminated());
        assert!(!worker.is_ready.load(Ordering::SeqCst));
    }
}
