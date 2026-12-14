# hawkbitrs [![codecov](https://lhthomaswitte.github.io/hawkbit-rs/badges/flat.svg)](https://lhthomaswitte.github.io/hawkbit-rs/) [![CI](https://github.com/LHThomasWitte/hawkbit-rs/workflows/CI/badge.svg)](https://github.com/LHThomasWitte/hawkbit-rs/actions)

This module contains a couple of [Rust](https://www.rust-lang.org) crates
to implement [Eclipse hawkBit](https://www.eclipse.org/hawkbit/) clients:

- [hawkbit](hawkbit/): high-level client-side API [![](https://img.shields.io/crates/v/hawkbit.svg)](https://crates.io/crates/hawkbit) [![](https://docs.rs/hawkbit/badge.svg)](https://docs.rs/hawkbit/)
- [hawkbit_mock](hawkbit_mock/): mock server to use for testing
  [![](https://img.shields.io/crates/v/hawkbit_mock.svg)](https://crates.io/crates/hawkbit_mock)
  [![](https://docs.rs/hawkbit_mock/badge.svg)](https://docs.rs/hawkbit_mock/)

Some DDI endpoints are not implemented yet, see [doc/unimplemented.md](doc/unimplemented.md).
