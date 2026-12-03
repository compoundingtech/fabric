//! One explicit TLS provider for peer transports and release downloads.

use std::sync::{Arc, LazyLock};

use rustls::crypto::CryptoProvider;

pub(crate) fn provider() -> Arc<CryptoProvider> {
    static PROVIDER: LazyLock<Arc<CryptoProvider>> =
        LazyLock::new(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    PROVIDER.clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{Context, Result};
    use iroh::{Endpoint, endpoint::presets};
    use rustls::NamedGroup;
    use std::time::Duration;

    const ALPN: &[u8] = b"fabric/crypto-test/0";

    async fn endpoint(provider: Arc<CryptoProvider>) -> Result<Endpoint> {
        Ok(Endpoint::builder(presets::Minimal)
            .crypto_provider(provider)
            .clear_ip_transports()
            .bind_addr("127.0.0.1:0")?
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await?)
    }

    async fn negotiate(server_provider: Arc<CryptoProvider>, expected: NamedGroup) -> Result<()> {
        let client = endpoint(provider()).await?;
        let server = endpoint(server_provider).await?;
        let addr = iroh::EndpointAddr::new(server.id()).with_ip_addr(server.bound_sockets()[0]);
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            let (outgoing, incoming) = tokio::join!(client.connect(addr, ALPN), async {
                server
                    .accept()
                    .await
                    .context("no incoming connection")?
                    .await
                    .context("accept")
            });
            let outgoing = outgoing?;
            let incoming = incoming?;
            for (side, connection) in [("client", &outgoing), ("server", &incoming)] {
                let data = connection.handshake_data().context("no handshake data")?;
                let data = data
                    .downcast::<noq::crypto::rustls::HandshakeData>()
                    .map_err(|_| anyhow::anyhow!("unexpected handshake data type"))?;
                println!(
                    "{side}: negotiated {:?}",
                    data.negotiated_key_exchange_group
                );
                assert_eq!(data.negotiated_key_exchange_group, Some(expected));
            }
            outgoing.close(0u32.into(), b"proof complete");
            Ok::<_, anyhow::Error>(())
        })
        .await;
        client.close().await;
        server.close().await;
        result??;
        Ok(())
    }

    #[tokio::test]
    async fn iroh_prefers_hybrid_mlkem() -> Result<()> {
        assert_eq!(provider().kx_groups[0].name(), NamedGroup::X25519MLKEM768);
        negotiate(provider(), NamedGroup::X25519MLKEM768).await
    }

    #[tokio::test]
    async fn iroh_falls_back_to_ring_x25519() -> Result<()> {
        let mut ring = rustls::crypto::ring::default_provider();
        ring.kx_groups = vec![rustls::crypto::ring::kx_group::X25519];
        negotiate(Arc::new(ring), NamedGroup::X25519).await
    }
}
