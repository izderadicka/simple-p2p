#![allow(dead_code)]

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
    vec,
};

use anyhow::Result;
use iroh::{Endpoint, EndpointAddr, PublicKey};
use iroh_blobs::store::fs::FsStore;
use iroh_gossip::TopicId;
use tokio::sync::mpsc;
use tracing::error;

use crate::{
    channel::{Message, Ticket},
    command::Command,
    config::Args,
    whisper::{Whisper, WhisperMessage},
};

#[macro_export]
macro_rules! output {
    ($context:ident, $($arg:tt)*) => {
        {
        let msg = format!($($arg)*);
        $context.print(msg).await;
        }

    };
}

#[derive(Clone)]
pub struct PeersDirectory {
    inner: Arc<RwLock<PeersDirectoryInner>>,
}

impl PeersDirectory {
    pub fn new() -> Self {
        PeersDirectory {
            inner: Arc::new(RwLock::new(PeersDirectoryInner::new())),
        }
    }

    pub fn add_peer(&self, public_key: PublicKey, name: String) -> Option<Arc<str>> {
        self.inner.write().unwrap().add_peer(public_key, name)
    }

    pub fn find_by_id(&self, public_key: &PublicKey) -> Option<Arc<str>> {
        let db = self.inner.read().unwrap();
        db.find_by_id(public_key)
    }

    pub fn find_by_name(&self, name: &str) -> Option<PublicKey> {
        self.inner.read().unwrap().find_by_name(name).cloned()
    }

    pub fn friendly_name(&self, id: &PublicKey) -> String {
        let short_id = id.fmt_short().to_string();
        let name = self
            .find_by_id(&id)
            .map(|name| format!("[{name}:{short_id}]"))
            .unwrap_or_else(|| format!("[{short_id}]"));
        name
    }

    pub fn peers(&self) -> Vec<PublicKey> {
        self.inner.read().unwrap().peers.keys().cloned().collect()
    }
}

struct PeersDirectoryInner {
    peers: HashMap<PublicKey, Arc<str>>,
    names: HashMap<String, PublicKey>,
}

impl PeersDirectoryInner {
    fn new() -> Self {
        PeersDirectoryInner {
            peers: HashMap::new(),
            names: HashMap::new(),
        }
    }

    fn add_peer(&mut self, public_key: PublicKey, name: String) -> Option<Arc<str>> {
        let existing = self.peers.insert(public_key, Arc::from(name.as_str()));
        self.names.insert(name, public_key);
        existing
    }

    fn find_by_id(&self, public_key: &PublicKey) -> Option<Arc<str>> {
        self.peers.get(public_key).cloned()
    }

    fn find_by_name(&self, name: &str) -> Option<&PublicKey> {
        self.names.get(name)
    }
}

#[derive(Clone)]
pub struct Context {
    inner: Arc<ContextInner>,
}

impl Context {
    pub async fn new(
        args: &Args,
        topic_id: TopicId,
        topic_endpoints: Vec<EndpointAddr>,
        output_sender: mpsc::Sender<String>,
        input_sender: mpsc::Sender<Command>,
        whisper_sender: mpsc::Sender<WhisperMessage>,
        gossip_sender: mpsc::Sender<Vec<u8>>,
    ) -> Result<Self> {
        let peers = PeersDirectory::new();
        let store = args.init_store().await?;

        let endpoint = args.init_endpoint().await?;

        let downloader = store.downloader(&endpoint);
        let whisper = Whisper::new(
            endpoint.clone(),
            whisper_sender,
            Duration::from_secs(args.conn_timeout / 2),
            100,
        );
        Ok(Context {
            inner: Arc::new(ContextInner {
                peers,
                store,
                downloader,
                endpoint,
                topic_id,
                topic_endpoints,
                identity: args.identity.clone(),
                data_dir: args.data_dir.clone(),
                output_sender,
                input_sender,
                whisper,
                gossip_sender,
            }),
        })
    }

    pub fn ticket(&self, full: bool) -> Ticket {
        let my_id = self.endpoint().id();
        let mut endpoints: Vec<EndpointAddr> = vec![my_id.into()];
        if full {
            endpoints.extend(self.peers().peers().into_iter().take(5).map(|id| id.into()));
        }
        let ticket = Ticket {
            topic: self.topic_id().clone(),
            endpoints,
        };
        ticket
    }

    pub fn peers(&self) -> &PeersDirectory {
        &self.inner.peers
    }

    pub fn store(&self) -> &FsStore {
        &self.inner.store
    }

    pub fn downloader(&self) -> &iroh_blobs::api::downloader::Downloader {
        &self.inner.downloader
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.inner.endpoint
    }

    pub fn topic_id(&self) -> &TopicId {
        &self.inner.topic_id
    }

    pub fn topic_endpoints(&self) -> &Vec<EndpointAddr> {
        &self.inner.topic_endpoints
    }

    pub fn identity(&self) -> &str {
        &self.inner.identity
    }

    pub fn data_dir(&self) -> &Path {
        self.inner.data_dir.as_path()
    }

    pub async fn print(&self, msg: String) {
        self.inner
            .output_sender
            .send(msg)
            .await
            .inspect_err(|_| error!("Cannot print"))
            .ok();
    }

    pub fn input_sender(&self) -> mpsc::Sender<Command> {
        self.inner.input_sender.clone()
    }

    pub async fn send_command(&self, cmd: Command) {
        self.inner
            .input_sender
            .send(cmd)
            .await
            .inspect_err(|_| error!("Cannot send command"))
            .ok();
    }

    pub async fn send_message(&self, msg: Message) {
        self.send_command(Command::Message(msg)).await;
    }

    pub fn whisper(&self) -> &Whisper {
        &self.inner.whisper
    }

    pub async fn send_gossip(&self, data: Vec<u8>) -> Result<()> {
        self.inner
            .gossip_sender
            .send(data)
            .await
            .map_err(Into::into)
    }
}

struct ContextInner {
    peers: PeersDirectory,
    store: FsStore,
    downloader: iroh_blobs::api::downloader::Downloader,
    endpoint: Endpoint,
    topic_id: TopicId,
    topic_endpoints: Vec<EndpointAddr>,
    identity: String,
    data_dir: PathBuf,
    output_sender: mpsc::Sender<String>,
    input_sender: mpsc::Sender<Command>,
    whisper: Whisper,
    gossip_sender: mpsc::Sender<Vec<u8>>,
}
