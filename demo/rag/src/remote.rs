//! Parquet files on Hugging Face, read over HTTP range requests, so only the
//! columns a pass needs are downloaded.
//!
//! The reads are blocking: parquet's synchronous reader asks for a column
//! chunk one page at a time, so memory stays at a few blocks however large
//! the file's row groups are (its async reader fetches whole column chunks,
//! over a GB for the documents' text). Run it off the async runtime.

use std::collections::{HashMap, VecDeque};
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use parquet::errors::ParquetError;
use parquet::file::reader::{ChunkReader, Length};
use reqwest::StatusCode;
use reqwest::blocking::Client;
use reqwest::header::{CONTENT_LENGTH, RANGE};

use crate::http::{backoff, header_text};

/// How often a block is requested before its error is returned.
const MAX_TRIES: u32 = 5;
/// How long one block request may take.
const TIMEOUT: Duration = Duration::from_secs(600);
/// Bytes per range request: parquet reads a column's pages in many small,
/// mostly sequential reads, served from these blocks.
const BLOCK_SIZE: u64 = 8 << 20;
/// Blocks kept, the least recently used dropped first.
const KEEP_BLOCKS: usize = 8;

/// A remote file as parquet's reader reads it. Every request follows
/// Hugging Face's redirect again: it points at signed CDN URLs that expire.
#[derive(Clone)]
pub struct RemoteFile {
    inner: Arc<Inner>,
}

struct Inner {
    http: Client,
    url: String,
    size: u64,
    /// Bytes downloaded.
    fetched: AtomicU64,
    blocks: Mutex<BlockCache>,
}

#[derive(Default)]
struct BlockCache {
    blocks: HashMap<u64, Bytes>,
    /// Block numbers, least recently used first.
    order: VecDeque<u64>,
}

impl BlockCache {
    fn get(&mut self, number: u64) -> Option<Bytes> {
        let block = self.blocks.get(&number)?.clone();
        self.touch(number);
        Some(block)
    }

    fn insert(&mut self, number: u64, block: Bytes) {
        self.blocks.insert(number, block);
        self.touch(number);
        if self.order.len() > KEEP_BLOCKS
            && let Some(oldest) = self.order.pop_front()
        {
            self.blocks.remove(&oldest);
        }
    }

    fn touch(&mut self, number: u64) {
        self.order.retain(|kept| *kept != number);
        self.order.push_back(number);
    }
}

impl RemoteFile {
    /// The file at `url`, its size from a HEAD request.
    pub fn open(url: String) -> Result<RemoteFile> {
        let http = Client::builder().timeout(TIMEOUT).build()?;
        let response = http.head(&url).send().with_context(|| url.clone())?;
        if response.status() != StatusCode::OK {
            bail!("{url}: {}", response.status());
        }
        let size: u64 = header_text(response.headers(), CONTENT_LENGTH)
            .parse()
            .unwrap_or_default();
        if size == 0 {
            bail!("{url}: no Content-Length");
        }
        let blocks = Mutex::new(BlockCache::default());
        let inner = Inner {
            http,
            url,
            size,
            fetched: AtomicU64::new(0),
            blocks,
        };
        Ok(RemoteFile {
            inner: Arc::new(inner),
        })
    }

    pub fn size(&self) -> u64 {
        self.inner.size
    }

    /// Bytes downloaded so far.
    pub fn fetched(&self) -> u64 {
        self.inner.fetched.load(Ordering::Relaxed)
    }

    /// The whole file, for a small one.
    pub fn download(&self) -> Result<Bytes> {
        let size = usize::try_from(self.inner.size)?;
        self.read_at(0, size)
    }

    /// `length` bytes from `start`, which must be in the file.
    fn read_at(&self, start: u64, length: usize) -> Result<Bytes> {
        let end = start + length as u64;
        if end > self.inner.size {
            bail!(
                "{}: bytes {start}-{end} are past its end, {}",
                self.inner.url,
                self.inner.size
            );
        }
        let first = self.block(start / BLOCK_SIZE)?;
        let offset = (start % BLOCK_SIZE) as usize;
        if offset + length <= first.len() {
            return Ok(first.slice(offset..offset + length)); // no copy
        }
        let mut bytes = BytesMut::with_capacity(length);
        let mut position = start;
        while position < end {
            let block = self.block(position / BLOCK_SIZE)?;
            let offset = (position % BLOCK_SIZE) as usize;
            let take = (block.len() - offset).min((end - position) as usize);
            bytes.extend_from_slice(&block[offset..offset + take]);
            position += take as u64;
        }
        Ok(bytes.freeze())
    }

    /// Block `number`, from the cache or downloaded.
    fn block(&self, number: u64) -> Result<Bytes> {
        let mut cache = self.inner.blocks.lock().expect("a block download panicked");
        if let Some(block) = cache.get(number) {
            return Ok(block);
        }
        let start = number * BLOCK_SIZE;
        let end = (start + BLOCK_SIZE).min(self.inner.size);
        let block = self.get_range(start, end)?;
        self.inner
            .fetched
            .fetch_add(block.len() as u64, Ordering::Relaxed);
        cache.insert(number, block.clone());
        Ok(block)
    }

    /// Bytes `start..end`, requested again after any error, with backoff: a
    /// download of a GB has a few.
    fn get_range(&self, start: u64, end: u64) -> Result<Bytes> {
        let mut attempt = 0;
        loop {
            let error = match self.get_range_once(start, end) {
                Ok(bytes) => return Ok(bytes),
                Err(error) => error,
            };
            attempt += 1;
            if attempt == MAX_TRIES {
                return Err(error);
            }
            std::thread::sleep(backoff(attempt - 1));
        }
    }

    fn get_range_once(&self, start: u64, end: u64) -> Result<Bytes> {
        let url = &self.inner.url;
        let what = format!("{url}: range {start}-{}", end - 1);
        let request = self
            .inner
            .http
            .get(url)
            .header(RANGE, format!("bytes={start}-{}", end - 1));
        let response = request.send().with_context(|| what.clone())?;
        if response.status() != StatusCode::PARTIAL_CONTENT {
            bail!("{what}: {}", response.status());
        }
        let bytes = response.bytes().with_context(|| what.clone())?;
        if bytes.len() as u64 != end - start {
            bail!("{what}: got {} bytes", bytes.len());
        }
        Ok(bytes)
    }
}

impl Length for RemoteFile {
    fn len(&self) -> u64 {
        self.inner.size
    }
}

impl ChunkReader for RemoteFile {
    type T = RemoteReader;

    fn get_read(&self, start: u64) -> parquet::errors::Result<RemoteReader> {
        Ok(RemoteReader {
            file: self.clone(),
            position: start,
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.read_at(start, length)
            .map_err(|error| ParquetError::External(error.into()))
    }
}

/// A [`Read`] of a [`RemoteFile`] from a position to its end.
pub struct RemoteReader {
    file: RemoteFile,
    position: u64,
}

impl Read for RemoteReader {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let left = self.file.inner.size.saturating_sub(self.position);
        let offset_in_block = self.position % BLOCK_SIZE;
        let length = (buffer.len() as u64)
            .min(left)
            .min(BLOCK_SIZE - offset_in_block) as usize;
        if length == 0 {
            return Ok(0);
        }
        let bytes = self
            .file
            .read_at(self.position, length)
            .map_err(std::io::Error::other)?;
        buffer[..length].copy_from_slice(&bytes);
        self.position += length as u64;
        Ok(length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_least_recently_used_block_goes_first() {
        let mut cache = BlockCache::default();
        for number in 0..KEEP_BLOCKS as u64 {
            cache.insert(number, Bytes::new());
        }
        assert!(cache.get(0).is_some()); // 1 is now the least recently used
        cache.insert(99, Bytes::new());
        assert!(cache.get(1).is_none());
        assert!(cache.get(0).is_some() && cache.get(99).is_some());
        assert_eq!(cache.blocks.len(), KEEP_BLOCKS);
    }
}
