use std::{path::PathBuf, time::Duration};

use anyhow::Result;
use clap::{Parser, Subcommand};
use iroh::{Endpoint, RelayMode, SecretKey, discovery::mdns::MdnsDiscovery};
use iroh_blobs::store::{
    GcConfig,
    fs::{
        FsStore,
        options::{BatchOptions, InlineOptions, Options, PathOptions},
    },
};
use iroh_gossip::TopicId;
use tokio::fs;

#[derive(Parser, Debug)]
pub struct Args {
    #[arg(long, short, help = "Data directory", default_value = "./test-data")]
    pub data_dir: PathBuf,
    #[arg(long, short, alias = "name", help = "User name", required = true)]
    pub identity: String,
    #[arg(long, short, help = "Enforce creation of new topic", action = clap::ArgAction::SetTrue)]
    pub new_topic: bool,
    #[arg(long, help = "Disable mDNS (local LAN) discovery", action = clap::ArgAction::SetTrue)]
    pub disable_mdns: bool,
    #[arg(long, help = "Enable DHT discovery (your record will be published in BitTorrent Mainline DHT)", action = clap::ArgAction::SetTrue)]
    pub enable_dht: bool,
    #[arg(long, help = "Disable public (number-0) relays", action = clap::ArgAction::SetTrue)]
    pub disable_relays: bool,
    #[arg(long, help = "Connection timeout - seconds", default_value = "60")]
    pub conn_timeout: u64,
    #[command(subcommand)]
    pub command: CliCommand,
}

#[derive(Subcommand, Debug)]
pub enum CliCommand {
    Start,
    Join { ticket: String },
}

impl Args {
    pub async fn load_topic(&self) -> Result<TopicId> {
        let file = self.data_dir.join("topic").with_extension("bin");
        if fs::try_exists(&file).await? && !self.new_topic {
            let topic_data = fs::read(file).await?;
            let topic_arr: [u8; 32] = topic_data[..].try_into()?;
            Ok(TopicId::from_bytes(topic_arr))
        } else {
            let topic = TopicId::from_bytes(rand::random());
            fs::write(&file, topic.as_bytes()).await?;
            Ok(topic)
        }
    }

    pub async fn load_identity(&self) -> Result<SecretKey> {
        let file = self.data_dir.join(&self.identity).with_extension("id");
        if fs::try_exists(&file).await? {
            let key_data = fs::read(file).await?;
            if key_data.len() != 32 {
                anyhow::bail!("Secret key must be 32 bytes");
            }
            let key_ref: &[u8; 32] = key_data[..].try_into()?;
            Ok(SecretKey::from_bytes(key_ref))
        } else {
            let key = SecretKey::generate(&mut rand::rng());
            fs::write(&file, key.to_bytes()).await?;
            Ok(key)
        }
    }

    pub async fn init_endpoint(&self) -> Result<Endpoint> {
        let secret_key = self.load_identity().await?;

        let mut builder = if self.disable_relays {
            Endpoint::empty_builder(RelayMode::Disabled)
        } else {
            Endpoint::builder().relay_mode(RelayMode::Default)
        };

        let mut transport_config = iroh::endpoint::TransportConfig::default();
        transport_config.max_idle_timeout(Some(Duration::from_secs(self.conn_timeout).try_into()?));
        builder = builder
            .secret_key(secret_key.clone())
            .transport_config(transport_config);

        if !self.disable_mdns {
            let mdns = MdnsDiscovery::builder();
            builder = builder.discovery(mdns);
        }

        if self.enable_dht {
            let dht_discovery = iroh::discovery::pkarr::dht::DhtDiscovery::builder()
                .secret_key(secret_key.clone())
                .include_direct_addresses(self.disable_relays);
            builder = builder.discovery(dht_discovery);
        }

        let endpoint = builder.bind().await?;
        Ok(endpoint)
    }

    pub async fn init_store(&self) -> Result<FsStore> {
        let path = self.data_dir.join(format!("store-{}", self.identity));
        let options = Options {
            path: PathOptions::new(&path),
            inline: InlineOptions::default(),
            batch: BatchOptions::default(),
            gc: Some(GcConfig {
                add_protected: None,
                interval: Duration::from_secs(60),
            }),
        };
        let store = FsStore::load_with_opts(path.join("store.db"), options).await?;
        Ok(store)
    }

    pub fn init_logging(&self) {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .init();
    }
}
