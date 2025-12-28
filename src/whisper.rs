use std::sync::Arc;

use iroh::{
    Endpoint, PublicKey,
    protocol::{AcceptError, ProtocolHandler},
};
use tokio::{io::AsyncWriteExt as _, sync::mpsc};
use tracing::debug;

pub const ALPN: &[u8] = b"iz/whisper/0";

pub struct WhisperMessage {
    pub from: PublicKey,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct Whisper {
    inner: Arc<WhisperInner>,
}

impl Whisper {
    pub fn new(endpoint: Endpoint, sender: mpsc::Sender<WhisperMessage>) -> Self {
        let inner = WhisperInner { endpoint, sender };
        Whisper {
            inner: Arc::new(inner),
        }
    }

    pub async fn send(&self, remote_id: PublicKey, data: Vec<u8>) -> anyhow::Result<()> {
        let connection = self.inner.endpoint.connect(remote_id, ALPN).await?;
        let mut sender = connection.open_uni().await?;
        sender.write_all(&data).await?;
        sender.flush().await?;
        debug!("Sent whisper to {}", remote_id);
        sender.finish()?;
        connection.closed().await;
        Ok(())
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
            let mut receiver = connection.accept_uni().await?;
            let data = receiver
                .read_to_end(1024)
                .await
                .map_err(AcceptError::from_err)?;
            debug!("Received whisper from {} len {}", peer_id, data.len());
            // As per docs it's better to close the connection explicitly when we're done
            connection.close(0u8.into(), b"Done");
            self.inner
                .sender
                .send(WhisperMessage {
                    from: peer_id,
                    data,
                })
                .await
                .map_err(AcceptError::from_err)?;
            debug!("Connection from {} to be closed", peer_id);

            Ok(())
        }
    }
}

#[derive(Debug)]
struct WhisperInner {
    endpoint: Endpoint,
    sender: mpsc::Sender<WhisperMessage>,
}
