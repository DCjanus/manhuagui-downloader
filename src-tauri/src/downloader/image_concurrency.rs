use parking_lot::Mutex;
use tokio::sync::Notify;

pub(super) struct ImageConcurrency {
    state: Mutex<State>,
    changed: Notify,
}

struct State {
    limit: usize,
    in_use: usize,
}

impl ImageConcurrency {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            state: Mutex::new(State { limit, in_use: 0 }),
            changed: Notify::new(),
        }
    }

    pub(super) fn set_limit(&self, limit: usize) {
        let mut state = self.state.lock();
        let increased = limit > state.limit;
        state.limit = limit;
        if increased {
            self.changed.notify_waiters();
        }
    }

    pub(super) async fn acquire(&self) -> ImagePermit<'_> {
        loop {
            // Subscribe before checking capacity so a release cannot be missed.
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock();
                if state.in_use < state.limit {
                    state.in_use += 1;
                    return ImagePermit(self);
                }
            }
            changed.await;
        }
    }
}

pub(super) struct ImagePermit<'a>(&'a ImageConcurrency);

impl Drop for ImagePermit<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.in_use -= 1;
        if state.in_use < state.limit {
            self.0.changed.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ImageConcurrency;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    fn poll<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[tokio::test]
    async fn resizing_applies_to_waiting_downloads() {
        let concurrency = ImageConcurrency::new(2);
        let first = concurrency.acquire().await;
        let second = concurrency.acquire().await;
        let waiting = concurrency.acquire();
        tokio::pin!(waiting);
        assert!(poll(waiting.as_mut()).is_pending());

        concurrency.set_limit(1);
        drop(first);
        assert!(poll(waiting.as_mut()).is_pending());

        concurrency.set_limit(2);
        let Poll::Ready(third) = poll(waiting.as_mut()) else {
            panic!("an increase should free a slot");
        };
        let waiting = concurrency.acquire();
        tokio::pin!(waiting);
        assert!(poll(waiting.as_mut()).is_pending());

        concurrency.set_limit(1);
        drop(second);
        assert!(poll(waiting.as_mut()).is_pending());
        drop(third);
        assert!(poll(waiting.as_mut()).is_ready());
    }
}
