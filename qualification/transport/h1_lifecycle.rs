use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::Duration;

use eggserve_core::primitives::canonical::{Response, ResponseBody, StatusCode};
use eggserve_core::server::{service_fn, LifecycleState, Request, RuntimeConfig, Server, ShutdownResult};
use eggserve_core::tls::{pqc, require_hybrid_tcp_config, ClientAuthMode};
use rustls::pki_types::PrivatePkcs8KeyDer;
use rustls::{NamedGroup, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Notify};
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

const BUDGET: Duration = Duration::from_secs(20);

fn setup() -> (Server, TlsConnector, SocketAddr) {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let pair = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec!["localhost".into()])
        .unwrap()
        .self_signed(&pair)
        .unwrap();
    let tls = require_hybrid_tcp_config(
        vec![cert.der().clone()],
        PrivatePkcs8KeyDer::from(pair.serialize_der()).into(),
        ClientAuthMode::Disabled,
        &[],
        vec![],
        false,
    ).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let mut client = pqc::require_hybrid_client_config(roots, None).unwrap();
    client.alpn_protocols = vec![b"http/1.1".to_vec()];
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let config = RuntimeConfig::builder()
        .bind(addr)
        .tls_config(tls)
        .graceful_shutdown_timeout(Duration::from_secs(5))
        .build().unwrap();
    let server = Server::builder().runtime(config)
        .from_std_listener(listener).unwrap()
        .build().unwrap();
    (server, TlsConnector::from(Arc::new(client)), addr)
}

fn response() -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .body(ResponseBody::Bytes(b"held-ok".to_vec()))
        .unwrap()
}

async fn request(connector: &TlsConnector, addr: SocketAddr, path: &str) -> TlsStream<TcpStream> {
    let mut stream = connector.connect("localhost".try_into().unwrap(),
        TcpStream::connect(addr).await.unwrap()).await.unwrap();
    assert_eq!(stream.get_ref().1.alpn_protocol(), Some(b"http/1.1".as_slice()));
    assert_eq!(stream.get_ref().1.negotiated_key_exchange_group().unwrap().name(),
        NamedGroup::X25519MLKEM768);
    stream.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    stream
}

async fn assert_response(mut stream: TlsStream<TcpStream>) {
    let mut body = Vec::new();
    stream.read_to_end(&mut body).await.unwrap();
    assert!(body.starts_with(b"HTTP/1.1 200 "));
    assert!(body.ends_with(b"\r\n\r\nheld-ok"));
}

#[tokio::test]
async fn core_wait_is_active_not_passive_completion() {
    tokio::time::timeout(BUDGET, async {
        let (server, connector, addr) = setup();
        let handle = server.start_with_service(service_fn(|_: Request| async {
            Ok(response())
        })).await.unwrap();
        handle.ready().await.unwrap();
        assert_eq!(handle.local_addr(), addr);
        assert_eq!(handle.state(), LifecycleState::Running);
        assert_response(request(&connector, addr, "/ready").await).await;
        assert_eq!(handle.wait().await.unwrap(), ShutdownResult::Clean);
        assert!(TcpStream::connect(addr).await.is_err());
        println!("Core wait initiated shutdown without a separate shutdown request");
    }).await.expect("idle lifecycle fixture deadline");
}

#[tokio::test]
async fn single_owner_waits_for_signal_then_drains_active_h1() {
    tokio::time::timeout(BUDGET, async {
        let (server, connector, addr) = setup();
        let admitted = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let service_entered = admitted.clone();
        let service_release = release.clone();
        let service = service_fn(move |req: Request| {
            let entered = service_entered.clone();
            let release = service_release.clone();
            async move {
                assert_eq!(req.connection().scheme.as_str(), "https");
                if req.head().target().path_bytes() == b"/held" {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(response())
            }
        });
        let (ready_tx, ready_rx) = oneshot::channel();
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        let (draining_tx, draining_rx) = oneshot::channel();
        let owner = tokio::spawn(async move {
            let handle = server.start_with_service(service).await.unwrap();
            handle.ready().await.unwrap();
            ready_tx.send(handle.local_addr()).unwrap();
            loop {
                if handle.state().is_terminal() {
                    panic!("unexpected terminal state before requested shutdown");
                }
                tokio::select! {
                    result = &mut stop_rx => {
                        result.unwrap();
                        handle.shutdown();
                        assert_eq!(handle.state(), LifecycleState::Draining);
                        draining_tx.send(()).unwrap();
                        break;
                    }
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {}
                }
            }
            handle.wait().await.unwrap()
        });
        assert_eq!(ready_rx.await.unwrap(), addr);
        assert_response(request(&connector, addr, "/idle").await).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!owner.is_finished());
        let active = request(&connector, addr, "/held").await;
        admitted.notified().await;
        stop_tx.send(()).unwrap();
        draining_rx.await.unwrap();
        assert!(!owner.is_finished());
        release.notify_one();
        assert_response(active).await;
        assert_eq!(owner.await.unwrap(), ShutdownResult::Clean);
        assert!(TcpStream::connect(addr).await.is_err());
        println!("single owner preserved readiness, active handler, and clean completion");
    }).await.expect("active lifecycle fixture deadline");
}
