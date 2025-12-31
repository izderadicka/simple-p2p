use std::sync::Arc;

use anyhow::Result;
use iroh::{
    Endpoint, PublicKey,
    endpoint::Connection,
    protocol::{AcceptError, ProtocolHandler},
};
use lru::LruCache;
use tokio::{
    io::AsyncWriteExt as _,
    sync::{Mutex, mpsc},
};
use tracing::debug;

pub const ALPN: &[u8] = b"iz/whisper/0";

type Entry = Arc<Mutex<Option<CacheEntry>>>;

#[derive(Debug)]
struct CacheEntry {
    conn: Connection,
    last_used: std::time::Instant,
}

#[derive(Debug)]
struct ConnCache {
    cache: Mutex<LruCache<PublicKey, Entry>>,
    endpoint: Endpoint,
}

impl ConnCache {
    pub fn new(endpoint: Endpoint, capacity: usize) -> Self {
        assert!(capacity > 0);
        ConnCache {
            cache: Mutex::new(LruCache::new(capacity.try_into().unwrap())),
            endpoint,
        }
    }

    pub async fn get(&self, remote_id: &PublicKey) -> Result<Connection> {
        // get Entry Mutex
        let entry = {
            let mut cache = self.cache.lock().await;
            cache
                .get_or_insert(remote_id.clone(), || Arc::new(Mutex::new(None)))
                .clone()
        };

        // get or open connection
        let mut entry = entry.lock().await;
        if let Some(entry) = &mut *entry {
            if entry.conn.close_reason().is_none() {
                entry.last_used = std::time::Instant::now();
                return Ok(entry.conn.clone());
            }
        }
        let conn = self.endpoint.connect(*remote_id, ALPN).await?;
        *entry = Some(CacheEntry {
            conn: conn.clone(),
            last_used: std::time::Instant::now(),
        });
        Ok(conn)
    }

    pub async fn invalidate(&self, remote_id: &PublicKey) {
        let mut cache = self.cache.lock().await;
        cache.pop(remote_id);
    }
}

pub struct WhisperMessage {
    pub from: PublicKey,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct Whisper {
    inner: Arc<WhisperInner>,
}

impl Whisper {
    pub fn new(
        endpoint: Endpoint,
        sender: mpsc::Sender<WhisperMessage>,
        timeout: std::time::Duration,
        cache_capacity: usize,
    ) -> Self {
        let inner = WhisperInner {
            sender,
            timeout,
            cache: ConnCache::new(endpoint, cache_capacity),
        };
        Whisper {
            inner: Arc::new(inner),
        }
    }

    pub async fn send(&self, remote_id: PublicKey, data: &[u8]) -> anyhow::Result<()> {
        let connection = self.inner.cache.get(&remote_id).await?;
        async fn do_send(connection: Connection, data: &[u8]) -> Result<()> {
            let mut sender = connection.open_uni().await?;
            sender.write_all(data).await?;
            sender.flush().await?;

            sender.finish()?;
            Ok(())
        }

        match do_send(connection, data).await {
            Ok(()) => {
                debug!("Sent whisper to {}", remote_id);
                Ok(())
            }
            Err(err) => {
                debug!(
                    "Failed to send whisper to {} on first attempt, error {}, retrying",
                    remote_id, err
                );
                self.inner.cache.invalidate(&remote_id).await;
                // retry one with new connection
                let connection = self.inner.cache.get(&remote_id).await?;
                do_send(connection, data).await
            }
        }
    }
}

impl ProtocolHandler for Whisper {
    fn accept(
        &self,
        connection: iroh::endpoint::Connection,
    ) -> impl Future<Output = Result<(), AcceptError>> + Send {
        async move {
            let peer_id = connection.remote_id();
            debug!("Whisper Connection accepted {}", peer_id);
            let sender = self.inner.sender.clone();
            let timeout = self.inner.timeout;
            tokio::spawn(async move {
                loop {
                    match tokio::time::timeout(timeout, connection.accept_uni()).await {
                        Ok(Ok(mut receiver)) => {
                            let data = receiver
                                .read_to_end(1024)
                                .await
                                .map_err(AcceptError::from_err)?;
                            debug!("Received whisper from {} len {}", peer_id, data.len());
                            // As per docs it's better to close the connection explicitly when we're done

                            sender
                                .send(WhisperMessage {
                                    from: peer_id,
                                    data,
                                })
                                .await
                                .map_err(AcceptError::from_err)?;
                        }
                        Err(_) => {
                            debug!("Connection from {} timed out, closing", peer_id);
                            connection.close(0u8.into(), b"Timeout");

                            break;
                        }
                        Ok(Err(err)) => {
                            use iroh::endpoint::ConnectionError::*;
                            match err {
                                ConnectionClosed(_) | ApplicationClosed(_) | LocallyClosed => {
                                    debug!(
                                        "Connection from {} already closed: {}, dropping",
                                        peer_id, err
                                    )
                                }

                                _ => {
                                    debug!("Connection from {} error: {}, dropping", peer_id, err)
                                }
                            }
                            break;
                        }
                    }
                }

                Ok::<(), anyhow::Error>(())
            });

            Ok(())
        }
    }
}

#[derive(Debug)]
struct WhisperInner {
    sender: mpsc::Sender<WhisperMessage>,
    timeout: std::time::Duration,
    cache: ConnCache,
}
