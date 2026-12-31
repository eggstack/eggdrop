use std::{env, fs, io::Write, path::PathBuf, sync::Arc, time::Duration};

use eggserve_core::tls::pqc;
use futures_util::StreamExt;
use rustls::{NamedGroup, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::{client_async, tungstenite::Message};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = env::args().collect();
    let dir = PathBuf::from(&args[2]);
    if args[1] == "generate" {
        let pair = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".into()])
            .unwrap().self_signed(&pair).unwrap();
        fs::write(dir.join("cert.der"), cert.der()).unwrap();
        fs::write(dir.join("key.der"), pair.serialize_der()).unwrap();
        return;
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut roots = RootCertStore::empty();
        if args[1] != "untrusted" {
            roots.add(rustls::pki_types::CertificateDer::from(
                fs::read(dir.join("cert.der")).unwrap())).unwrap();
        }
        let mut config = if args[1] == "classical" {
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider()))
                .with_protocol_versions(&[&rustls::version::TLS13]).unwrap()
                .with_root_certificates(roots).with_no_client_auth()
        } else {
            pqc::require_hybrid_client_config(roots, None).unwrap()
        };
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let endpoint = format!("127.0.0.1:{}", args[3]);
        let dns = if args[1] == "wrong-name" { "wrong.invalid" } else { "localhost" };
        let connection = TlsConnector::from(Arc::new(config)).connect(
            dns.try_into().unwrap(), TcpStream::connect(endpoint).await.unwrap()).await;
        if matches!(args[1].as_str(), "wrong-name" | "untrusted" | "classical") {
            assert!(connection.is_err(), "unqualified TLS handshake accepted");
            return;
        }
        let mut stream = connection.unwrap();
        let session = stream.get_ref().1;
        assert_eq!(session.alpn_protocol(), Some(b"http/1.1".as_slice()));
        assert_eq!(session.negotiated_key_exchange_group().unwrap().name(),
            NamedGroup::X25519MLKEM768);
        if args[1] == "ws" {
            let uri = format!("wss://localhost:{}/", args[3]);
            let (mut socket, reply) = client_async(uri, stream).await.unwrap();
            assert_eq!(reply.status().as_u16(), 101);
            let message = socket.next().await.unwrap().unwrap();
            match message {
                Message::Text(text) => std::io::stdout().write_all(text.as_bytes()).unwrap(),
                other => panic!("unexpected WebSocket message: {other:?}"),
            }
            socket.close(None).await.unwrap();
        } else {
            stream.write_all(format!("GET {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", args[4]).as_bytes()).await.unwrap();
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).await.unwrap();
            assert!(bytes.starts_with(b"HTTP/1.1 200 "));
            std::io::stdout().write_all(&bytes).unwrap();
        }
    }).await.expect("fixture TLS deadline");
}
