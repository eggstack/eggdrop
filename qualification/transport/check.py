"""Qualify pinned, published transport crates outside the EggDrop runtime graph."""

import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import tarfile
import tempfile
import tomllib
import urllib.request

RELEASE_COMMIT = "1c9e92a03302a151b4eae8a523f783fa8808f74e"
ARCHIVES = {
    "eggserve-core": ("0.5.4", "93176b82ea9a2d385a23995bb5480d119368423328929735a0cc1f850a8a59ca"),
    "eggserve-h3": ("0.5.4", "4482c486493f7d609138bf9f77cb7c1ab95d2aa1e655802d15b270a23a9f51ca"),
}
REQUIRED = {
    "eggserve-server": ("0.5.4", "cdab9456549ee6115cdaf336a89f0269d76b31d15f0e4db594426a805fd9d70e"),
    "eggserve-primitives": ("0.2.6", "dece49a3aa9d0d31293ef8cfad9383479e4443797e804cb24f25948c7a36384d"),
    "eggnet-tls": ("0.2.7", "c85f4412835948f2cbead10e8934f59a358d653dc64461e98c012b6cb3e42ac6"),
}
ARCHIVE_LIMIT = 16 * 1024 * 1024
EXPANDED_LIMIT = 64 * 1024 * 1024
TEST_SOURCE = Path(__file__).resolve().with_name("transport_contract.rs")
LIFECYCLE_SOURCE = Path(__file__).resolve().with_name("h1_lifecycle.rs")


def acquire(name, dest):
    version, digest = ARCHIVES[name]
    stem = f"{name}-{version}"
    url = f"https://static.crates.io/crates/{name}/{stem}.crate"
    with urllib.request.urlopen(url, timeout=60) as response:
        if response.geturl() != url:
            raise RuntimeError("unexpected registry redirect")
        data = response.read(ARCHIVE_LIMIT + 1)
    if len(data) > ARCHIVE_LIMIT or hashlib.sha256(data).hexdigest() != digest:
        raise RuntimeError(f"{stem}: archive size or SHA-256 mismatch")
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        seen = set()
        total = 0
        members = archive.getmembers()
        for member in members:
            path = PurePosixPath(member.name)
            if (
                not path.parts or path.parts[0] != stem
                or path.is_absolute() or ".." in path.parts or "\\" in member.name
                or member.name in seen or not (member.isfile() or member.isdir())
            ):
                raise RuntimeError(f"{stem}: invalid archive member")
            seen.add(member.name)
            total += member.size
            if total > EXPANDED_LIMIT:
                raise RuntimeError(f"{stem}: expansion limit exceeded")
        archive.extractall(dest, members=members, filter="data")
    package = dest / stem
    provenance = json.loads((package / ".cargo_vcs_info.json").read_text(encoding="utf-8"))
    if provenance != {"git": {"sha1": RELEASE_COMMIT}, "path_in_vcs": f"crates/{name}"}:
        raise RuntimeError(f"{stem}: provenance mismatch")
    lock = tomllib.loads((package / "Cargo.lock").read_text(encoding="utf-8"))
    required = REQUIRED | ({"eggserve-h3": ARCHIVES["eggserve-h3"]} if name == "eggserve-core" else {})
    for dependency, (version, checksum) in required.items():
        matches = [p for p in lock["package"] if p["name"] == dependency]
        if len(matches) != 1 or (
            matches[0].get("version"), matches[0].get("checksum"), matches[0].get("source")
        ) != (version, checksum, "registry+https://github.com/rust-lang/crates.io-index"):
            raise RuntimeError(f"{stem}: unqualified locked {dependency}")
    if any(p.get("source", "").startswith("git+") for p in lock["package"]):
        raise RuntimeError(f"{stem}: unexpected git source")
    print(f"Verified registry archive {stem}: {digest}", flush=True)
    return package


def run_tests(package, features, target, count, test=None):
    cmd = [
        "cargo", "test", "--locked", "--manifest-path", str(package / "Cargo.toml"),
        "--features", features, "--test", target,
    ]
    cmd += ["--"]
    if test:
        cmd += [test, "--exact"]
    cmd += ["--test-threads=1", "--nocapture"]
    print("Running", " ".join(cmd), flush=True)
    result = subprocess.run(cmd, capture_output=True, text=True, errors="replace", timeout=1200)
    print(result.stdout, flush=True)
    print(result.stderr, flush=True)
    if result.returncode:
        raise RuntimeError(f"{target}: cargo exited {result.returncode}")
    if not re.search(rf"test result: ok\. {count} passed; 0 failed; 0 ignored;", result.stdout):
        raise RuntimeError(f"{target}: expected exactly {count} executed passing tests")


def main():
    with tempfile.TemporaryDirectory(prefix="eggdrop-transport-") as directory:
        dest = Path(directory)
        core = acquire("eggserve-core", dest)
        h3 = acquire("eggserve-h3", dest)
        manifest = core / "Cargo.toml"
        with manifest.open("a", encoding="utf-8") as output:
            output.write('\n[[test]]\nname = "eggdrop_transport_contract"\npath = "tests/eggdrop_transport_contract.rs"\n')
        shutil.copyfile(TEST_SOURCE, core / "tests/eggdrop_transport_contract.rs")
        with manifest.open("a", encoding="utf-8") as output:
            output.write('\n[[test]]\nname = "eggdrop_h1_lifecycle"\npath = "tests/eggdrop_h1_lifecycle.rs"\n')
        shutil.copyfile(LIFECYCLE_SOURCE, core / "tests/eggdrop_h1_lifecycle.rs")
        run_tests(core, "tls-pqc", "eggdrop_h1_lifecycle", 2)
        features = "tls-pqc,http2,http3"
        run_tests(core, features, "eggdrop_transport_contract", 2)
        run_tests(core, features, "app_server_consumer", 1, "bridge_tls_transport_parity")
        run_tests(core, features, "http2_runtime", 1, "cleartext_prior_knowledge_multiplexes_and_maps_metadata")
        run_tests(core, features, "http3_runtime", 1, "h3_peer_close_wakes_detached_request_lifecycle")
        run_tests(h3, "pqc", "strict_pqc", 1, "strict_hybrid_serves_h3_and_rejects_classical_or_untrusted_clients")


if __name__ == "__main__":
    main()
