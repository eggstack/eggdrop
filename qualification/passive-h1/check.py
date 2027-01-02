"""Build an isolated, nonshipping EggDrop wheel against a frozen EggServe source."""
import os
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

BASE = "ac8fba5415776c54a0eb9ae509844fc1f5543e9b"
UPSTREAM = "a514d797a4b5b3ca45fb5c45c97914e35f5a7f15"
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def run(*args, cwd=None, env=None, timeout=1200):
    subprocess.run(args, cwd=cwd, env=env, timeout=timeout, check=True)


def replace(source, old, new):
    if source.count(old) != 1:
        raise RuntimeError("frozen source anchor changed: " + old[:70])
    return source.replace(old, new)


def main():
    upstream = Path(sys.argv[1]).resolve()
    actual = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=upstream, text=True).strip()
    if actual != UPSTREAM:
        raise RuntimeError("unexpected EggServe revision")
    run("git", "diff", "--exit-code", cwd=upstream)
    for name in ("Cargo.toml", "Cargo.lock", "src/lib.rs", "src/websocket.rs"):
        expected = subprocess.check_output(["git", "show", BASE + ":" + name], cwd=ROOT)
        actual = subprocess.check_output(["git", "show", "HEAD:" + name], cwd=ROOT)
        if actual != expected:
            raise RuntimeError("frozen EggDrop source changed: " + name)
    with tempfile.TemporaryDirectory(prefix="eggdrop-passive-h1-") as directory:
        private = Path(directory)
        work = private / "eggdrop"
        work.mkdir()
        for name in ("Cargo.toml", "Cargo.lock", "pyproject.toml", "LICENSE", "NOTICE"):
            shutil.copy2(ROOT / name, work / name)
        for name in ("src", "python", "tests"):
            shutil.copytree(ROOT / name, work / name)
        manifest = work / "Cargo.toml"
        source = manifest.read_text(encoding="utf-8")
        source = replace(source, "[dependencies]\n", """[dependencies]
eggserve-core = { version = "=0.5.4", default-features = false, features = ["tls-pqc"] }
rustls = { version = "0.23.46", default-features = false, features = ["std", "ring"] }
tokio-rustls = { version = "0.26", default-features = false, features = ["ring"] }
rcgen = "0.14"
""")
        source += "\n[patch.crates-io]\n"
        for name in ("eggserve-core", "eggserve-server", "eggserve-primitives",
                     "eggserve-static", "eggserve-h3", "eggnet-tls"):
            source += name + " = { path = " + json.dumps((upstream / "crates" / name).as_posix()) + " }\n"
        manifest.write_text(source, encoding="utf-8")
        lib = work / "src/lib.rs"
        source = lib.read_text(encoding="utf-8")
        source = replace(source, "use eggserve_server::{Request, RuntimeConfig, Server, Service, ServiceError, ServiceFuture};",
                         "use eggserve_core::server::{RuntimeConfig, Server};\nuse eggserve_server::{Request, Service, ServiceError, ServiceFuture};")
        source = replace(source, "    control: eggserve_server::ServerControl,", """    control: FixtureControl,""")
        source = replace(source, "#[pyclass]\nstruct NativeServer", """struct FixtureControl {
    address: SocketAddr,
    stop: tokio::sync::watch::Sender<bool>,
}
impl FixtureControl {
    fn local_addr(&self) -> SocketAddr { self.address }
    fn shutdown(&self) { let _ = self.stop.send(true); }
}

#[pyclass]
struct NativeServer""")
        # Only disposable fixture source is changed; the existing application
        # bridge, admission, bounds, prebound listener and Python APIs remain.
        source = replace(source, "    let listener = listener\n", """    let dir = std::path::PathBuf::from(std::env::var_os("EGGDROP_FIXTURE_IDENTITY")
        .ok_or_else(|| PyValueError::new_err("fixture identity missing"))?);
    fn bounded_der(path: &std::path::Path) -> PyResult<Vec<u8>> {
        use std::io::Read;
        let file = std::fs::File::open(path)?;
        if !file.metadata()?.is_file() { return Err(PyValueError::new_err("fixture identity not regular")); }
        let mut bytes = Vec::new();
        file.take(65537).read_to_end(&mut bytes)?;
        if bytes.is_empty() || bytes.len() > 65536 {
            return Err(PyValueError::new_err("fixture identity size"));
        }
        Ok(bytes)
    }
    let cert = rustls::pki_types::CertificateDer::from(bounded_der(&dir.join("cert.der"))?);
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(bounded_der(&dir.join("key.der"))?);
    let tls = eggserve_core::tls::require_hybrid_tcp_config(
        vec![cert], key.into(), eggserve_core::tls::ClientAuthMode::Disabled,
        &[], vec![], false,
    ).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let listener = listener
""")
        source = replace(source, "                        .bind(SocketAddr::new(ip, port))\n",
                         "                        .bind(SocketAddr::new(ip, port))\n                        .tls_config(tls)\n")
        source = replace(source, "                    let handle = builder", "                    let mut handle = builder")
        source = replace(source, """                    let (control, mut completion) = handle.into_parts();
                    ready_tx
                        .send(Ok(control))
                        .map_err(|_| "caller dropped startup".to_owned())?;
                    completion.wait().await.map_err(|e| e.to_string())?;
""", """                    handle.ready().await.map_err(|e| e.to_string())?;
                    let (stop, mut stop_rx) = tokio::sync::watch::channel(false);
                    ready_tx.send(Ok(FixtureControl { address: handle.local_addr(), stop }))
                        .map_err(|_| "caller dropped startup".to_owned())?;
                    let result = tokio::select! {
                        completion = handle.wait_passive() => completion,
                        _ = stop_rx.changed() => {
                            handle.shutdown();
                            handle.wait_passive().await
                        }
                    }.map_err(|e| e.to_string())?;
                    if result != eggserve_core::server::ShutdownResult::Clean {
                        return Err(format!("fixture terminal result: {result:?}"));
                    }
""")
        lib.write_text(source, encoding="utf-8")
        ws = work / "src/websocket.rs"
        source = ws.read_text(encoding="utf-8")
        source = replace(source, 'scope.set_item("scheme", "ws")?;',
                         'scope.set_item("scheme", if connection.scheme.as_str() == "https" { "wss" } else { "ws" })?;')
        ws.write_text(source, encoding="utf-8")
        (work / "src/bin").mkdir()
        shutil.copy2(HERE / "client.rs", work / "src/bin/rehearsal_client.rs")
        os.environ["CARGO_TARGET_DIR"] = str(work / "target")
        run("cargo", "update", "--workspace", cwd=work)
        import tomllib
        lock = tomllib.loads((work / "Cargo.lock").read_text(encoding="utf-8"))
        for name in ("eggserve-core", "eggserve-server", "eggserve-primitives", "eggserve-static", "eggnet-tls"):
            rows = [p for p in lock["package"] if p["name"] == name]
            assert len(rows) == 1 and "source" not in rows[0], (name, rows)
        graph = subprocess.check_output(["cargo", "tree", "--locked", "--charset", "ascii", "-e", "normal,build"], cwd=work, text=True, encoding="utf-8")
        assert "eggserve-h3 v" not in graph and "h2 v" not in graph, graph
        print(graph, flush=True)
        run("cargo", "build", "--locked", "--bin", "rehearsal_client", cwd=work)
        exe = work / "target/debug" / ("rehearsal_client.exe" if os.name == "nt" else "rehearsal_client")
        identity = private / "identity"
        identity.mkdir()
        run(str(exe), "generate", str(identity))
        run("maturin", "build", "--locked", "--interpreter", sys.executable, "-o", str(private / "dist"), cwd=work)
        wheels = list((private / "dist").glob("*.whl"))
        assert len(wheels) == 1
        run(sys.executable, "-m", "pip", "install", "--force-reinstall", str(wheels[0]))
        env = dict(os.environ, EGGDROP_FIXTURE_IDENTITY=str(identity), EGGDROP_FIXTURE_CLIENT=str(exe))
        env["PYTHONPATH"] = str(work / "tests")
        run(sys.executable, str(HERE / "test_h1.py"), cwd=private, env=env, timeout=180)
        # Independently exercise exact upstream real listener, forced abort and terminal failures.
        os.environ["CARGO_TARGET_DIR"] = str(private / "upstream-target")
        run("cargo", "test", "--locked", "-p", "eggserve-core", "--features", "tls-pqc",
            "--lib", "server::handle::tests::", "--", "--test-threads=1", cwd=upstream)
        print("Frozen disposable H1 wheel and upstream lifecycle gates passed", flush=True)


if __name__ == "__main__":
    main()
