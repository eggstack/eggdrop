# Installation

EggDrop currently installs from source, not PyPI. Use Python 3.11 or newer (the tested matrix is CPython 3.12 and 3.14t) and Rust 1.89 or newer. A native toolchain for your operating system must be available.

## Build a wheel

```sh
git clone https://github.com/eggstack/eggdrop.git
cd eggdrop
python -m venv .venv
```

Activate the virtual environment (`source .venv/bin/activate` on POSIX or `.venv\Scripts\Activate.ps1` in PowerShell), then run:

```sh
python -m pip install maturin==1.14.1
maturin build --locked --interpreter python -o dist
```

Install the wheel produced in `dist/` using its filename, or on POSIX `python -m pip install dist/eggdrop-*.whl`. Check the import:

```sh
python -c "from eggdrop import Server, ThreadedServer, WSGIServer, RSGIServer; print('EggDrop installed')"
```

The installed `eggdrop --help` and `python -m eggdrop --help` commands are equivalent.
See the [CLI guide](guides/cli.md) for foreground serving.

## Free-threaded Python

Create the environment with a free-threaded CPython interpreter, such as `python3.14t -m venv .venv-ft`, or the corresponding interpreter path on Windows. Activate it, then repeat the wheel build with that environment's Python and use a separate output directory. The extension module supports free threading; a compatible application and dependencies are also required.

```sh
python -c "import sys, sysconfig; assert sysconfig.get_config_var('Py_GIL_DISABLED'); assert not sys._is_gil_enabled(); import eggdrop; assert not sys._is_gil_enabled()"
```

Use [ThreadedServer](guides/asgi.md#multiple-serving-loops), [WSGIServer](guides/wsgi.md), or [RSGIServer](guides/rsgi.md) for multiple Python worker threads. Ordinary CPython retains the GIL; overlapping I/O is not proof of parallel Python computation. No general speedup is guaranteed.

## Framework examples

From the repository, install the pinned example/test dependencies using Python 3.12 or newer:

```sh
python -m pip install -r requirements-framework.txt
python examples/fastapi_app.py
```

The package itself has no FastAPI, Flask, Django or Granian runtime dependency. For a minimal example without external frameworks, run `python examples/hello.py`.

[Back to README](../README.md)
