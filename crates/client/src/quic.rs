//! QUIC transport for the data plane (DESIGN.md §6, transport option).
//!
//! The frame format is identical to the TCP transport — the same
//! length-prefixed header + BitPacker body — but the multiplexing model is
//! different, and that difference is the point:
//!
//! * **TCP**: one byte stream carries every request and response, matched
//!   by correlation id. A lost segment stalls *every* in-flight request
//!   behind it (head-of-line blocking), because the kernel must deliver the
//!   stream in order.
//! * **QUIC**: each request opens its own bidirectional stream — the
//!   request is written on one direction, the response read from the other.
//!   Streams are independently ordered, so a loss on one only delays that
//!   request. Correlation ids are unnecessary: the stream *is* the
//!   correlation.
//!
//! Connections are established with TLS 1.3 (QUIC requires it). The broker
//! presents a self-signed certificate generated at startup, and this client
//! accepts it: the data plane has no authentication story yet (M5/M6), so
//! verifying a name here would imply a guarantee that does not exist.

use std::net::SocketAddr;
use std::sync::Arc;

use brahmaputra_protocol::{decode_payload, encode_payload, ApiKey, FrameHeader};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use quinn::{ClientConfig, Endpoint, EndpointConfig, MtuDiscoveryConfig, TransportConfig};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::{DigitallySignedStruct, SignatureScheme};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};

use crate::error::ClientError;

/// ALPN protocol identifier for the Brahmaputra data plane over QUIC.
pub const ALPN: &[u8] = b"brahmaputra/1";
const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;

/// Bytes a single stream may have outstanding before the peer must ack.
/// A record batch can be megabytes, and quinn's default (1.25 MB, sized
/// for a 100 ms internet path) means one large batch fills the window and
/// stalls the sender mid-request.
const STREAM_RECEIVE_WINDOW: u32 = 32 * 1024 * 1024;
/// Bytes in flight across all streams of a connection.
const CONNECTION_WINDOW: u32 = 256 * 1024 * 1024;

/// How many datagrams quinn hands the kernel in one segmentation-offload
/// batch (`MAX_TRANSMIT_SEGMENTS` in its connection driver). To the kernel
/// that batch is a single UDP datagram carrying several segments.
const GSO_BATCH_SEGMENTS: u16 = 10;
/// The most a single IPv4 UDP datagram can carry: 65,535 less the IP and
/// UDP headers.
const MAX_UDP_DATAGRAM_PAYLOAD: u16 = 65_507;
/// The largest datagram MTU discovery may settle on. Ten of them must fit
/// one UDP datagram, or the kernel refuses every full offload batch with
/// `EMSGSIZE` — which quinn's socket layer treats as a successful send,
/// because that error is also what an MTU probe above the interface MTU
/// returns. With the old 9,000-byte bound, a 1 MiB record on loopback lost
/// its first few batches that way, the sender read the silence as a black
/// hole and spent the rest of the connection in 1,200-byte datagrams
/// without offload: ~90 MB/s where the same path does three times that.
const MAX_DISCOVERED_UDP_PAYLOAD: u16 = 6_500;
const _: () = assert!(
    MAX_DISCOVERED_UDP_PAYLOAD as u32 * GSO_BATCH_SEGMENTS as u32
        <= MAX_UDP_DATAGRAM_PAYLOAD as u32,
    "a full offload batch must fit one UDP datagram"
);
const _: () = assert!(
    MAX_DISCOVERED_UDP_PAYLOAD >= 1200,
    "below QUIC's minimum datagram"
);

/// The largest UDP payload this endpoint advertises and probes for.
/// `BRAHMAPUTRA_QUIC_MAX_UDP_PAYLOAD` overrides the 6,500-byte default, for
/// diagnosing a path that loses large datagrams. While segmentation offload
/// is on, the override is clamped so a full batch still fits one datagram.
fn max_udp_payload() -> u16 {
    let requested = std::env::var("BRAHMAPUTRA_QUIC_MAX_UDP_PAYLOAD")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|value| (1200..=65527).contains(value))
        .unwrap_or(MAX_DISCOVERED_UDP_PAYLOAD);
    clamp_udp_payload(requested, segmentation_offload())
}

/// Bound `requested` so that, with offload on, `GSO_BATCH_SEGMENTS`
/// datagrams of that size never exceed what one UDP datagram can carry.
fn clamp_udp_payload(requested: u16, offload: bool) -> u16 {
    if offload {
        requested.min(MAX_UDP_DATAGRAM_PAYLOAD / GSO_BATCH_SEGMENTS)
    } else {
        requested
    }
}

/// Whether to let quinn hand the kernel several datagrams per send (UDP
/// GSO). `BRAHMAPUTRA_QUIC_GSO=0` turns it off, again for diagnosis.
fn segmentation_offload() -> bool {
    std::env::var("BRAHMAPUTRA_QUIC_GSO").map_or(true, |value| value != "0")
}

/// Advertise capacity for jumbo datagrams without assuming that the path can
/// carry them. Transport discovery starts small and only grows after probes
/// are acknowledged; standard-MTU paths retain their smaller packet size.
pub fn datacenter_endpoint_config() -> EndpointConfig {
    let mut config = EndpointConfig::default();
    config
        .max_udp_payload_size(max_udp_payload())
        .expect("valid QUIC UDP payload size");
    config
}

/// Give a QUIC endpoint's UDP socket the largest kernel buffers the host
/// allows.
///
/// The default is about 208 KiB a side — twenty-odd jumbo datagrams. A
/// receiver that is busy decrypting for a few hundred microseconds then
/// drops what arrives meanwhile, and the sender reads those drops as
/// congestion and as a black-holed path: its window stays at the minimum
/// and its datagrams fall back to 1,200 bytes, which is a 1 MiB record in
/// nine hundred packets at ~85 MB/s. Asking for 16 MiB lets the kernel
/// clamp to its own ceiling (`net.core.rmem_max`, 4 MiB on this host),
/// which is enough headroom that the receiver never has to be fast.
pub fn tune_udp_socket(socket: &std::net::UdpSocket) {
    let socket = socket2::SockRef::from(socket);
    // Failures only leave the defaults in place; the kernel silently
    // clamps an over-large request to its maximum.
    let _ = socket.set_recv_buffer_size(16 * 1024 * 1024);
    let _ = socket.set_send_buffer_size(16 * 1024 * 1024);
}

/// Retune quinn's defaults, which target a lossy ~100 ms internet path,
/// for the links a broker actually runs on.
///
/// Left alone, the defaults cost most of QUIC's throughput here: a 1 MiB
/// record nearly fills the default per-stream window, and the congestion
/// controller starts from a 333 ms RTT estimate on a sub-millisecond LAN.
/// These are *transport* parameters only — none of them weaken the
/// delivery, ordering or integrity guarantees.
pub fn tune_for_datacenter(transport: &mut TransportConfig) {
    transport.stream_receive_window(STREAM_RECEIVE_WINDOW.into());
    transport.receive_window(CONNECTION_WINDOW.into());
    transport.send_window(CONNECTION_WINDOW as u64);
    // The default 333 ms initial estimate makes the controller ramp as if
    // every peer were a satellite link. 5 ms is still conservative for a
    // datacentre and only seeds the estimate — measurement takes over.
    transport.initial_rtt(std::time::Duration::from_millis(5));
    // Start near a standard Ethernet MTU instead of the 1200 B floor;
    // MTU discovery still probes and backs off if the path is smaller.
    transport.initial_mtu(1350);
    let mut discovery = MtuDiscoveryConfig::default();
    discovery.upper_bound(max_udp_payload());
    transport.mtu_discovery_config(Some(discovery));
    transport.enable_segmentation_offload(segmentation_offload());
    transport.datagram_receive_buffer_size(Some(STREAM_RECEIVE_WINDOW as usize));
}

/// A QUIC connection to one broker. Cheap to clone; every request gets its
/// own bidirectional stream, so clones share the connection without
/// serialising behind each other.
#[derive(Clone)]
pub struct QuicConnection {
    connection: quinn::Connection,
    client_id: Option<String>,
    // Kept alive for the lifetime of the connection: dropping the endpoint
    // closes its UDP socket and with it every connection it created.
    _endpoint: Arc<Endpoint>,
}

impl QuicConnection {
    pub async fn connect(
        addr: SocketAddr,
        client_id: Option<String>,
        max_in_flight: usize,
        tls_settings: &crate::tls::TlsSettings,
    ) -> Result<QuicConnection, ClientError> {
        let bind: SocketAddr = if addr.is_ipv4() {
            "0.0.0.0:0".parse().expect("valid bind address")
        } else {
            "[::]:0".parse().expect("valid bind address")
        };
        let socket = std::net::UdpSocket::bind(bind).map_err(ClientError::Io)?;
        tune_udp_socket(&socket);
        let mut endpoint = Endpoint::new(
            datacenter_endpoint_config(),
            None,
            socket,
            Arc::new(quinn::TokioRuntime),
        )
        .map_err(ClientError::Io)?;

        let tls = crate::tls::client_config(tls_settings)?;
        let tls = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
            .map_err(|error| ClientError::Configuration(format!("quic tls config: {error}")))?;
        let mut config = ClientConfig::new(Arc::new(tls));

        let mut transport = TransportConfig::default();
        // One stream per in-flight request, plus headroom so a burst never
        // blocks on stream credit.
        transport.max_concurrent_bidi_streams((max_in_flight.max(1) as u32 * 4).into());
        tune_for_datacenter(&mut transport);
        config.transport_config(Arc::new(transport));
        endpoint.set_default_client_config(config);

        let connection = endpoint
            .connect(addr, "brahmaputra")
            .map_err(|error| ClientError::Configuration(format!("quic connect: {error}")))?
            .await
            .map_err(|error| ClientError::Configuration(format!("quic handshake: {error}")))?;

        Ok(QuicConnection {
            connection,
            client_id,
            _endpoint: Arc::new(endpoint),
        })
    }

    /// Transport statistics for this connection, for diagnosis: path MTU,
    /// datagrams and bytes each way, how many sends the socket API took
    /// (fewer than datagrams means segmentation offload is working), lost
    /// packets and congestion events.
    pub fn stats_summary(&self) -> String {
        let stats = self.connection.stats();
        format!(
            "mtu={} cwnd={} rtt_ms={:.2} udp_tx={{datagrams={} bytes={} ios={}}} udp_rx={{datagrams={} bytes={} ios={}}} lost={{packets={} bytes={}}} congestion_events={} black_holes={}",
            stats.path.current_mtu,
            stats.path.cwnd,
            stats.path.rtt.as_secs_f64() * 1000.0,
            stats.udp_tx.datagrams,
            stats.udp_tx.bytes,
            stats.udp_tx.ios,
            stats.udp_rx.datagrams,
            stats.udp_rx.bytes,
            stats.udp_rx.ios,
            stats.path.lost_packets,
            stats.path.lost_bytes,
            stats.path.congestion_events,
            stats.path.black_holes_detected,
        )
    }

    /// One request on its own bidirectional stream: write the framed
    /// request, finish our half so the broker sees a complete request, then
    /// read the response off the other half.
    pub async fn request(&self, api_key: ApiKey, body: &[u8]) -> Result<Bytes, ClientError> {
        let (mut send, mut recv) = self
            .connection
            .open_bi()
            .await
            .map_err(|error| connection_error("open stream", error))?;

        let frame = self.frame(api_key, body);
        send.write_all(&frame)
            .await
            .map_err(|error| ClientError::Io(std::io::Error::other(error)))?;
        send.finish()
            .map_err(|error| ClientError::Io(std::io::Error::other(error)))?;

        let response = recv
            .read_to_end(MAX_FRAME_BYTES)
            .await
            .map_err(|error| ClientError::Io(std::io::Error::other(error)))?;
        decode_response(Bytes::from(response))
    }

    /// Fire and forget (`acks=0`): write the request and close our half
    /// without waiting for anything back.
    pub async fn send(&self, api_key: ApiKey, body: &[u8]) -> Result<(), ClientError> {
        let mut send = self
            .connection
            .open_uni()
            .await
            .map_err(|error| connection_error("open stream", error))?;
        let frame = self.frame(api_key, body);
        send.write_all(&frame)
            .await
            .map_err(|error| ClientError::Io(std::io::Error::other(error)))?;
        send.finish()
            .map_err(|error| ClientError::Io(std::io::Error::other(error)))?;
        Ok(())
    }

    fn frame(&self, api_key: ApiKey, body: &[u8]) -> Bytes {
        // Correlation ids are meaningless per stream, but the header shape
        // is shared with TCP so brokers decode one frame format.
        let header = FrameHeader::new(api_key, 0, self.client_id.clone());
        let payload = encode_payload(&header, body);
        let mut framed = BytesMut::with_capacity(4 + payload.len());
        framed.put_u32(payload.len() as u32);
        framed.extend_from_slice(&payload);
        framed.freeze()
    }
}

fn decode_response(mut response: Bytes) -> Result<Bytes, ClientError> {
    if response.len() < 4 {
        return Err(ClientError::ConnectionClosed);
    }
    let length = response.get_u32() as usize;
    if response.len() < length {
        return Err(ClientError::ConnectionClosed);
    }
    let mut payload = response.split_to(length);
    decode_payload(&mut payload)?;
    Ok(payload)
}

fn connection_error(what: &str, error: quinn::ConnectionError) -> ClientError {
    match error {
        quinn::ConnectionError::ApplicationClosed(_)
        | quinn::ConnectionError::ConnectionClosed(_)
        | quinn::ConnectionError::LocallyClosed => ClientError::ConnectionClosed,
        other => ClientError::Io(std::io::Error::other(format!("quic {what}: {other}"))),
    }
}

/// The data plane has no server authentication yet, so the certificate is
/// accepted as-is. This is deliberately explicit rather than hidden behind
/// a "skip verification" flag: when authn lands (DESIGN.md §9.4), this is
/// the single place that has to change.
#[derive(Debug)]
pub(crate) struct AcceptAnyServerCert;

impl ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ED25519,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PKCS1_SHA256,
        ]
    }
}

impl Drop for QuicConnection {
    fn drop(&mut self) {
        // Diagnostic only: set BRAHMAPUTRA_QUIC_STATS to have every
        // connection report its transport counters as it closes. Off by
        // default; it exists to answer "was that the network or the
        // transport?" without a packet capture.
        if std::env::var_os("BRAHMAPUTRA_QUIC_STATS").is_some() {
            eprintln!("quic connection stats: {}", self.stats_summary());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn a_full_offload_batch_of_the_largest_datagram_fits_one_udp_datagram() {
        // quinn sends up to GSO_BATCH_SEGMENTS datagrams per socket call;
        // the kernel sees them as one UDP datagram and rejects anything
        // above the 16-bit length limit with EMSGSIZE, which quinn then
        // ignores as if it had been sent.
        // A diagnostic override cannot reintroduce the failure while
        // offload is on, and is honoured as given once offload is off.
        assert_eq!(clamp_udp_payload(9000, true), MAX_UDP_DATAGRAM_PAYLOAD / 10);
        assert_eq!(clamp_udp_payload(1400, true), 1400);
        assert_eq!(clamp_udp_payload(9000, false), 9000);
    }

    #[tokio::test]
    async fn quic_discovers_jumbo_paths_and_survives_dropped_oversized_datagrams() {
        for path_limit in [9000, 1400] {
            let certificate =
                rcgen::generate_simple_self_signed(vec!["brahmaputra".into()]).unwrap();
            let key =
                rustls_pki_types::PrivatePkcs8KeyDer::from(certificate.key_pair.serialize_der());
            let mut tls = rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![certificate.cert.der().clone()], key.into())
                .unwrap();
            tls.alpn_protocols = vec![ALPN.to_vec()];
            let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(
                quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap(),
            ));
            let mut transport = TransportConfig::default();
            tune_for_datacenter(&mut transport);
            server_config.transport_config(Arc::new(transport));
            let endpoint = Endpoint::new(
                datacenter_endpoint_config(),
                Some(server_config),
                std::net::UdpSocket::bind("127.0.0.1:0").unwrap(),
                Arc::new(quinn::TokioRuntime),
            )
            .unwrap();
            let server_address = endpoint.local_addr().unwrap();

            // A UDP relay models a path that silently drops oversized packets.
            // Its two directions share the same MTU, including discovery probes.
            let proxy = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let proxy_address = proxy.local_addr().unwrap();
            let dropped = Arc::new(AtomicUsize::new(0));
            let seen = Arc::new(AtomicUsize::new(0));
            let dropped_proxy = dropped.clone();
            let seen_proxy = seen.clone();
            let relay = tokio::spawn(async move {
                let mut client_address = None;
                let mut buffer = vec![0_u8; 65536];
                loop {
                    let (length, from) = proxy.recv_from(&mut buffer).await.unwrap();
                    let target = if from == server_address {
                        client_address.expect("client sent the initial packet")
                    } else {
                        client_address = Some(from);
                        server_address
                    };
                    if length > path_limit {
                        dropped_proxy.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    seen_proxy.fetch_max(length, Ordering::Relaxed);
                    proxy.send_to(&buffer[..length], target).await.unwrap();
                }
            });
            let server_endpoint = endpoint.clone();
            let (stop_server, stopped) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(async move {
                let connection = server_endpoint.accept().await.unwrap().await.unwrap();
                for _ in 0..8 {
                    let (mut send, mut recv) = connection.accept_bi().await.unwrap();
                    let frame = recv.read_to_end(MAX_FRAME_BYTES).await.unwrap();
                    send.write_all(&frame).await.unwrap();
                    send.finish().unwrap();
                }
                let _ = stopped.await;
                connection.close(0_u32.into(), b"test complete");
            });

            tokio::time::timeout(Duration::from_secs(20), async {
                let client =
                    QuicConnection::connect(proxy_address, None, 5, &crate::TlsSettings::default())
                        .await
                        .unwrap();
                if path_limit == 9000 {
                    // Check acknowledged discovery before bulk traffic. A busy
                    // UDP relay can lose packets in the kernel receive queue;
                    // Quinn may correctly fall back after that loss even when
                    // every MTU probe succeeded. The final MTU is not a record
                    // of the largest size that was successfully discovered.
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while client.connection.stats().path.current_mtu
                            != MAX_DISCOVERED_UDP_PAYLOAD
                        {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    })
                    .await
                    .expect("probes must be acknowledged up to the configured ceiling");
                }
                for sequence in 0..8 {
                    let payload: Vec<u8> = (0..512 * 1024)
                        .map(|index| ((index + sequence) % 251) as u8)
                        .collect();
                    let reply = client.request(ApiKey::Metadata, &payload).await.unwrap();
                    assert_eq!(reply.as_ref(), payload.as_slice());
                }
                let mtu = client.connection.stats().path.current_mtu;
                eprintln!(
                    "path limit={path_limit}, discovered MTU={mtu}, dropped={}, largest forwarded={}, stats={:?}",
                    dropped.load(Ordering::Relaxed),
                    seen.load(Ordering::Relaxed),
                    client.connection.stats().path
                );
                if path_limit == 9000 {
                    // The path would carry 9,000 bytes; the ceiling is ours,
                    // chosen so a full offload batch fits one UDP datagram.
                    assert_eq!(
                        seen.load(Ordering::Relaxed),
                        usize::from(MAX_DISCOVERED_UDP_PAYLOAD)
                    );
                    let stats = client.connection.stats();
                    // Where the kernel offers UDP segmentation offload, the
                    // 4 MiB of requests above must have gone out in batches:
                    // fewer socket calls than datagrams. With the old
                    // 9,000-byte ceiling every full batch was rejected.
                    if cfg!(target_os = "linux") {
                        assert!(
                            stats.udp_tx.ios < stats.udp_tx.datagrams,
                            "segmentation offload must batch datagrams: {} ios for {} datagrams",
                            stats.udp_tx.ios,
                            stats.udp_tx.datagrams
                        );
                    }
                } else {
                    assert!(dropped.load(Ordering::Relaxed) > 0);
                    assert!(mtu <= 1400, "oversized probes cannot raise the usable MTU");
                }
            })
            .await
            .expect("both paths must deliver every byte without stalling");
            let _ = stop_server.send(());
            server.await.unwrap();
            relay.abort();
            endpoint.close(0_u32.into(), b"test complete");
        }
    }
}
