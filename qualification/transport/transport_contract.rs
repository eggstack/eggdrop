use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes};
use eggserve_core::primitives::canonical::{Response, ResponseBody, StatusCode};
use eggserve_core::server::{service_fn, Http2Config, Http3Config, Request, RuntimeConfig, Server};
use eggserve_core::tls::{pqc, require_hybrid_tcp_config, ClientAuthMode};
use eggserve_h3::{h3, h3_quinn, quinn};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use rustls::{NamedGroup, ProtocolVersion, RootCertStore};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const PATH: &str = "/a%2Fb";
const QUERY: &str = "x=1%26y";
const AUTHORITY: &str = "localhost";
const BUDGET: Duration = Duration::from_secs(20);

fn init_provider() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn identity() -> (rcgen::KeyPair, rcgen::Certificate) {
    let pair = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec![AUTHORITY.to_owned()])
        .unwrap()
        .self_signed(&pair)
        .unwrap();
    (pair, cert)
}

fn assert_metadata(request: &Request, expected_version: &str, expected_alpn: &str) {
    let head = request.head();
    let conn = request.connection();
    assert_eq!(head.method().as_str(), "GET");
    assert_eq!(head.version().as_str(), expected_version);
    assert_eq!(head.target().path_bytes(), PATH.as_bytes());
    assert_eq!(head.target().query_bytes(), Some(QUERY.as_bytes()));
    assert_eq!(head.authority().unwrap().as_str(), AUTHORITY);
    assert_eq!(conn.scheme.as_str(), "https");
    assert!(conn.local_addr.unwrap().ip().is_loopback());
    assert!(conn.remote_addr.unwrap().ip().is_loopback());
    let tls = conn.tls.as_ref().unwrap();
    assert!(matches!(tls.protocol_version.as_deref(), Some("TLSv1_3" | "TLSv1.3")));
    assert_eq!(tls.alpn.as_deref(), Some(expected_alpn));
    let mut values = Vec::new();
    let mut hosts = Vec::new();
    for header in head.headers().iter() {
        assert!(!header.name.as_str().starts_with(':'));
        if header.name.as_str().eq_ignore_ascii_case("x-repeat") {
            values.push(header.value.as_bytes());
        }
        if header.name.as_str().eq_ignore_ascii_case("host") {
            hosts.push(header.value.as_bytes());
        }
    }
    assert_eq!(values, [b"one".as_slice(), b"two".as_slice()]);
    if expected_version == "HTTP/1.1" {
        assert_eq!(hosts, [AUTHORITY.as_bytes()]);
    } else {
        assert!(hosts.iter().all(|host| *host == AUTHORITY.as_bytes()));
    }
    println!(
        "transport contract: {expected_version} {expected_alpn}, authority={AUTHORITY}, ordinary-host-count={}, tls-present=true",
        hosts.len()
    );
}

fn strict_client(roots: RootCertStore, alpn: &[u8]) -> TlsConnector {
    let mut client = pqc::require_hybrid_client_config(roots, None).unwrap();
    client.alpn_protocols = vec![alpn.to_vec()];
    TlsConnector::from(Arc::new(client))
}

#[tokio::test]
async fn strict_tcp_listener_maps_h1_and_h2_and_rejects_invalid_trust() {
    tokio::time::timeout(BUDGET, async {
        init_provider();
        let (pair, cert) = identity();
        let cert_der: CertificateDer<'static> = cert.der().clone();
        let mut roots = RootCertStore::empty();
        roots.add(cert_der.clone()).unwrap();
        let tls = require_hybrid_tcp_config(
            vec![cert_der],
            PrivatePkcs8KeyDer::from(pair.serialize_der()).into(),
            ClientAuthMode::Disabled,
            &[],
            vec![],
            true,
        )
        .unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let service = service_fn(move |request: Request| {
            let counter = counter.clone();
            async move {
                let version = request.head().version().as_str();
                match version {
                    "HTTP/1.1" => assert_metadata(&request, version, "http/1.1"),
                    "HTTP/2" => assert_metadata(&request, version, "h2"),
                    other => panic!("unexpected version {other}"),
                }
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Response::builder()
                    .status(StatusCode::OK)
                    .body(ResponseBody::Bytes(b"transport-ok".to_vec()))
                    .unwrap())
            }
        });
        let cfg = RuntimeConfig::builder()
            .bind("127.0.0.1:0".parse().unwrap())
            .http2(Http2Config::default())
            .tls_config(tls)
            .build()
            .unwrap();
        let handle = Server::builder()
            .runtime(cfg)
            .build()
            .unwrap()
            .start_with_service(service)
            .await
            .unwrap();
        handle.ready().await.unwrap();
        let addr = handle.local_addr();

        for (name, trust) in [
            ("wrong.invalid", roots.clone()),
            (AUTHORITY, RootCertStore::empty()),
        ] {
            let result = strict_client(trust, b"h2")
                .connect(name.to_owned().try_into().unwrap(), TcpStream::connect(addr).await.unwrap())
                .await;
            assert!(result.is_err(), "invalid hostname or trust was accepted");
        }

        #[allow(deprecated)]
        let mut classical = rustls::crypto::ring::default_provider();
        classical.kx_groups.retain(|group| group.name() == NamedGroup::X25519);
        assert_eq!(classical.kx_groups.len(), 1);
        let classical = rustls::ClientConfig::builder_with_provider(Arc::new(classical))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots.clone())
            .with_no_client_auth();
        let refused = TlsConnector::from(Arc::new(classical))
            .connect(AUTHORITY.try_into().unwrap(), TcpStream::connect(addr).await.unwrap())
            .await;
        assert!(refused.is_err(), "strict hybrid accepted classical-only");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        let mut h1 = strict_client(roots.clone(), b"http/1.1")
            .connect(AUTHORITY.try_into().unwrap(), TcpStream::connect(addr).await.unwrap())
            .await
            .unwrap();
        assert_eq!(h1.get_ref().1.protocol_version(), Some(ProtocolVersion::TLSv1_3));
        assert_eq!(h1.get_ref().1.alpn_protocol(), Some(b"http/1.1".as_slice()));
        assert_eq!(h1.get_ref().1.negotiated_key_exchange_group().unwrap().name(), NamedGroup::X25519MLKEM768);
        h1.write_all(format!("GET {PATH}?{QUERY} HTTP/1.1\r\nHost: {AUTHORITY}\r\nX-Repeat: one\r\nX-Repeat: two\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        let mut response = Vec::new();
        h1.read_to_end(&mut response).await.unwrap();
        assert!(response.starts_with(b"HTTP/1.1 200 "));
        assert!(response.ends_with(b"\r\n\r\ntransport-ok"));

        let tls = strict_client(roots, b"h2")
            .connect(AUTHORITY.try_into().unwrap(), TcpStream::connect(addr).await.unwrap())
            .await
            .unwrap();
        assert_eq!(tls.get_ref().1.alpn_protocol(), Some(b"h2".as_slice()));
        assert_eq!(tls.get_ref().1.negotiated_key_exchange_group().unwrap().name(), NamedGroup::X25519MLKEM768);
        let (mut sender, conn) = hyper::client::conn::http2::handshake::<_, _, Full<Bytes>>(
            TokioExecutor::new(), TokioIo::new(tls)
        ).await.unwrap();
        let driver = tokio::spawn(conn);
        let request = hyper::Request::builder()
            .uri(format!("https://{AUTHORITY}{PATH}?{QUERY}"))
            .header("x-repeat", "one")
            .header("x-repeat", "two")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = sender.send_request(request).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), "transport-ok");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        drop(sender);
        driver.await.unwrap().unwrap();
        handle.shutdown();
        handle.wait().await.unwrap();
    })
    .await
    .expect("TCP transport fixture exceeded its deadline");
}

#[tokio::test]
async fn core_h3_maps_canonical_https_metadata() {
    tokio::time::timeout(BUDGET, async {
        init_provider();
        let (pair, cert) = identity();
        let identity_dir = TempDir::new().unwrap();
        let cert_path = identity_dir.path().join("cert.pem");
        let key_path = identity_dir.path().join("key.pem");
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, pair.serialize_pem()).unwrap();
        let cfg = RuntimeConfig::builder()
            .bind("127.0.0.1:0".parse::<SocketAddr>().unwrap())
            .http3(Http3Config { enabled: true, ..Http3Config::default() })
            .build()
            .unwrap();
        let handle = Server::builder()
            .runtime(cfg)
            .http3_identity(&cert_path, &key_path)
            .build()
            .unwrap()
            .start_with_service(service_fn(|request: Request| async move {
                assert_metadata(&request, "HTTP/3", "h3");
                Ok(Response::builder()
                    .status(StatusCode::OK)
                    .body(ResponseBody::Bytes(b"transport-ok".to_vec()))
                    .unwrap())
            }))
            .await
            .unwrap();
        handle.ready().await.unwrap();

        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let mut tls = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![b"h3".to_vec()];
        let client = quinn::ClientConfig::new(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(Arc::new(tls)).unwrap()
        ));
        let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        endpoint.set_default_client_config(client);
        let conn = endpoint.connect(handle.local_addr(), AUTHORITY).unwrap().await.unwrap();
        let (mut driver, mut sender) = h3::client::new(h3_quinn::Connection::new(conn.clone())).await.unwrap();
        let task = tokio::spawn(async move { std::future::poll_fn(|cx| driver.poll_close(cx)).await });
        let mut stream = sender.send_request(hyper::Request::builder()
            .uri(format!("https://{AUTHORITY}{PATH}?{QUERY}"))
            .header("x-repeat", "one")
            .header("x-repeat", "two")
            .body(())
            .unwrap()).await.unwrap();
        stream.finish().await.unwrap();
        assert_eq!(stream.recv_response().await.unwrap().status(), 200);
        let mut data = Vec::new();
        while let Some(chunk) = stream.recv_data().await.unwrap() {
            data.extend_from_slice(chunk.chunk());
        }
        assert_eq!(data, b"transport-ok");
        drop(stream);
        drop(sender);
        endpoint.close(0u32.into(), b"fixture complete");
        let _ = task.await;
        handle.shutdown();
        handle.wait().await.unwrap();
    })
    .await
    .expect("H3 transport fixture exceeded its deadline");
}
