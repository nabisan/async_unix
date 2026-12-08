use std::sync::{Arc, Mutex};

use crate::fd::WakeFd;

pub(crate) struct Inbox {
    done: Mutex<Vec<u64>>,
    waker: Arc<WakeFd>,
}

impl Inbox {
    pub(crate) fn new(waker: Arc<WakeFd>) -> Inbox {
        Inbox {
            done: Mutex::new(Vec::new()),
            waker,
        }
    }

    pub(crate) fn push(&self, id: u64) {
        self.done.lock().expect("inbox lock").push(id);
        self.waker.wake();
    }

    pub(crate) fn drain(&self, into: &mut Vec<u64>) {
        into.append(&mut self.done.lock().expect("inbox lock"));
    }
}
