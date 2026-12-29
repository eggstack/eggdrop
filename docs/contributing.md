# Contributing and testing

Use the [installation guide](installation.md) to build a wheel in an isolated environment. Install the pinned framework dependencies, then run:

```sh
python -m pip install -r requirements-framework.txt
cargo fmt --all -- --check
cargo check --locked
python scripts/check_source_comments.py
python -m unittest discover -s tests -v
```

Run the tests against the installed wheel, not an import-path substitute. Build and exercise ordinary and free-threaded Python; verify that the GIL stays disabled after the extension and application-framework imports on a free-threaded interpreter.

## Documentation and source style

- The README and user guides describe installation, APIs, examples and supported limitations. Keep feature usage synchronized with tests and examples.
- Put development plans in [plans/](../plans/) and qualification evidence in [qualification/](../qualification/README.md). Do not put milestones, task IDs, implementation plans or historical reports inside source code.
- Keep inline comments minimal. Prefer self-describing names and concise explanations only where an invariant, boundary or non-obvious safety condition needs explanation. Tests may explain what an assertion proves.
- Preserve existing behavior, licensing, dependency pins and the native qualification matrix.

The [examples](../examples/) are exercised by installed-wheel smoke tests. WSGI wire tests include Flask, Django and the stdlib wsgiref reference server. RSGI wire compatibility uses the pinned Granian 2.8.10 reference; this is a test dependency, not a runtime dependency.
