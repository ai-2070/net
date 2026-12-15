//! Golden vectors this crate owns, as `&'static str` constants.
//!
//! Package-safety, not convenience. The wasm test used to
//! `include_str!("../../tests/cross_lang_wire/aead_vector.json")` —
//! a path outside the package, so an unpacked `cargo package`
//! tarball of `net-mesh-wire` could not compile its own test target.
//! The JSON now lives under `src/`, which `cargo package` always
//! carries, and both consumers read the same constant: the wasm test
//! here and the core's `tests/cross_lang_wire.rs`, which additionally
//! asserts the repository copy under
//! `net/crates/net/tests/cross_lang_wire/` is byte-identical to it.
//!
//! Behind the `test-vectors` feature: production builds of a browser
//! leaf should not carry test data.

/// The cross-backend packet-AEAD golden vector (RFC 8439
/// ChaCha20-Poly1305, 12-byte nonce, 16-byte tag).
///
/// The `ring` backend seals it natively and the `chacha20poly1305`
/// backend seals it on wasm32; both must produce the pinned
/// ciphertext, or the AEAD seam has split the wire format between
/// native and browser nodes.
pub const AEAD_VECTOR: &str = include_str!("test_vectors/aead_vector.json");

/// `capability_part_single.json` — one capability part (`0x0C05`)
/// carrying one whole entry record.
pub const CAPABILITY_PART_SINGLE: &str = include_str!("test_vectors/capability_part_single.json");

/// `capability_part_packed.json` — one part packed with one record of
/// every entry kind: the canonical JSON body of each kind.
pub const CAPABILITY_PART_PACKED: &str = include_str!("test_vectors/capability_part_packed.json");

/// `capability_part_slices.json` — one entry carried as three slices.
pub const CAPABILITY_PART_SLICES: &str = include_str!("test_vectors/capability_part_slices.json");

/// `capability_part_tombstone.json` — a diff with a tombstone, forwarded.
pub const CAPABILITY_PART_TOMBSTONE: &str =
    include_str!("test_vectors/capability_part_tombstone.json");

/// `capability_part_refresh.json` — a refresh part.
pub const CAPABILITY_PART_REFRESH: &str = include_str!("test_vectors/capability_part_refresh.json");

/// `capability_part_repair.json` — `Want` and `NotHeld` (`0x0C06`).
pub const CAPABILITY_PART_REPAIR: &str = include_str!("test_vectors/capability_part_repair.json");

/// Every capability-part vector with its repository filename. The core's
/// `cross_lang_wire` test generates them (it has the Ed25519 key) and
/// asserts each is byte-identical to this package copy.
pub const CAPABILITY_PART_ALL: [(&str, &str); 6] = [
    ("capability_part_single.json", CAPABILITY_PART_SINGLE),
    ("capability_part_packed.json", CAPABILITY_PART_PACKED),
    ("capability_part_slices.json", CAPABILITY_PART_SLICES),
    ("capability_part_tombstone.json", CAPABILITY_PART_TOMBSTONE),
    ("capability_part_refresh.json", CAPABILITY_PART_REFRESH),
    ("capability_part_repair.json", CAPABILITY_PART_REPAIR),
];
