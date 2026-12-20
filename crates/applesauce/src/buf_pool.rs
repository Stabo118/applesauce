use crossbeam_channel::{bounded, Receiver, Sender};
use std::ops::{Deref, DerefMut};

#[derive(Clone)]
pub(crate) struct BufferPool {
    tx: Sender<Vec<u8>>,
    rx: Receiver<Vec<u8>>,
    buf_size: usize,
}

impl BufferPool {
    pub(crate) fn new(capacity: usize, buf_size: usize) -> Self {
        let (tx, rx) = bounded(capacity);
        Self { tx, rx, buf_size }
    }

    pub(crate) fn acquire(&self) -> PooledBuf {
        let buf = self
            .rx
            .try_recv()
            .unwrap_or_else(|_| vec![0u8; self.buf_size]);
        PooledBuf {
            buf,
            pool: self.tx.clone(),
            min_cap: self.buf_size,
        }
    }
}

pub(crate) struct PooledBuf {
    buf: Vec<u8>,
    pool: Sender<Vec<u8>>,
    min_cap: usize,
}

impl PooledBuf {
    pub(crate) fn resize(&mut self, new_len: usize, value: u8) {
        self.buf.resize(new_len, value);
    }

    pub(crate) fn truncate(&mut self, len: usize) {
        self.buf.truncate(len);
    }
}

impl Deref for PooledBuf {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.buf
    }
}

impl DerefMut for PooledBuf {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.buf
    }
}

impl Drop for PooledBuf {
    fn drop(&mut self) {
        let mut buf = std::mem::take(&mut self.buf);
        if buf.capacity() >= self.min_cap {
            buf.clear();
            let _ = self.pool.try_send(buf);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuses_dropped_buffer() {
        let pool = BufferPool::new(4, 128);
        let first = pool.acquire();
        let first_ptr = first.as_ptr();
        let first_cap = first.buf.capacity();
        drop(first);

        let second = pool.acquire();
        assert_eq!(second.as_ptr(), first_ptr);
        assert_eq!(second.buf.capacity(), first_cap);
    }
}
