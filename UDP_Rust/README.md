# udp-engine (Rust engine for udp.py)

Optional fast engine. udp.py runs it automatically when a binary is found, otherwise it uses its Python code.

## Where the binary is
- Build here:   `cd UDP_Rust && cargo build --release` -> `UDP_Rust/target/release/udp-engine` (`.exe` on Windows)
- Or let udp.py do it: `python3 udp.py --bin compile` -> builds and copies to `UDP_Rust/bin/udp-engine-<os>-<arch>`, prints the path
- Or download:  `python3 udp.py --bin get` (GitHub release of the git remote) -> same `bin/` folder
- Use another location: `--engine-path FILE` or env `UDP_MANIFEST_ENGINE` (the old `RSYS_UDP_ENGINE` still works)
- Check what udp.py picked: `python3 udp.py --help engine`

## Tests
`cargo test` (vectors in `tests/golden*` are committed; regenerate with `python3 tests/gen_golden.py`).
Loopback test: `python3 tests/smoke.py`.

Contract and wire format: `UDP_ENGINE_SPEC.md`.
