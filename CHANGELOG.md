# Changelog

All notable changes to this crate are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate
follows [Semantic Versioning](https://semver.org/) (pre-1.0: a minor bump may
break the API).

## [0.4.4] - 2026-12-23

### Changed

- The RLE / bit-packed encoder gives groups that follow each other one header, up to 63 of them,
  where each had its own. Dictionary ids of one bit take half the bytes, and those of eight bits
  a ninth less. `encode_hybrid`'s bytes change; what they decode to does not.

## [0.4.3] - 2026-12-23

### Fixed

- `encode::write_footer` (and so `write_file`) wrote each row group's compressed size as its
  `file_offset`, field 5 of `RowGroup`, and gave no `total_compressed_size`. It now writes the
  offset of the group's first page there, and the size in field 6. Column chunks' own offsets
  and sizes were right, so files written before read back correctly; a reader that places row
  groups by `file_offset` may be misled by them.
- The footer writer records `column_orders`, `TYPE_ORDER` for every column, three bytes each.
  It wrote `min_value` and `max_value` without them, and the format leaves such bounds undefined,
  so a strict reader may ignore them.

## [0.4.2] - 2026-12-19

### Changed

- Faster footer scans: about a quarter fewer instructions on a large footer (`scan_footer`
  on a 2.4 MB footer of 23,730 column chunks: 54.1M to 40.3M on arm64). Same results.
  - `Reader::var_u64` (and so every integer and length) reads a one-byte varint inline, and a
    longer one with a single bounds check when ten bytes remain, rather than one per byte.
  - The scan reads each column chunk in place into one buffer per scan, instead of setting
    up a 512-chunk buffer per row group and copying each chunk into it.
  - `StructReader::next_field` is always inlined, and `Reader::list_header` may be.
- A varint read that fails no longer moves the cursor.

## [0.4.1] - 2026-12-19

### Added

- `parquet::scan_footer_with`: `scan_footer` that also hands a callback each `FileMetaData`
  field the scan does not read itself (such as the schema), with the field's header and its
  value's bytes, so a caller reads the schema and the row groups in one walk of the footer.
  `scan_footer` is now `scan_footer_with` with a callback that ignores them.

## [0.4.0] - 2026-12-05

### Breaking

- `parquet::ColumnChunkInfo` has two new public fields, so struct literals need them or
  `..Default::default()`.

### Added

- `parquet::ColumnChunkInfo::encodings`: `ColumnMetaData.encodings`, the encodings a chunk's
  pages use, as a bit set of encoding codes.
- `parquet::ColumnChunkInfo::data_page_encodings`: the encodings of a chunk's data pages, from
  `ColumnMetaData.encoding_stats`, as the same kind of set.

## [0.3.0] - 2026-11-23

First release prepared for crates.io.

### Breaking

- `Error`, `values::Error`, `pages::Error` and `encode::EncodeError` are
  `#[non_exhaustive]`; exhaustive `match`es need a wildcard arm.
- `values::PlainValue::from_le_bytes(&[u8]) -> Self` is replaced by
  `from_le_prefix(&[u8]) -> Option<Self>`, which cannot panic on short input.
- Removed `encode::write_footer_copied` and `CopiedColumnMeta`,
  `CopiedRowGroupMeta`, `CopiedSchemaLeaf`. They were unused and wrote a
  fixed `created_by` string; build footers with `write_footer`.
- The encoder returns `EncodeError::Overflow` when a schema, row-group or
  column count, or a fixed width, does not fit its Thrift field, instead of
  silently truncating it.

### Added

- `Display` and `core::error::Error` for every error type;
  `pages::Error::source` exposes the Thrift or value error underneath.
- `pages::PageKind::name`.
- `Clone`, `Copy` and `Debug` for `encode::Column` and `RowGroupFooter`;
  `Debug` for `pages::Identity`.
- Crate-level documentation with tested examples, docs on every public item
  including its error cases, and a README whose examples run as doctests.
- `tests/malformed.rs`: random and mutated inputs for every parser.
- Cargo metadata, `rust-version = "1.83"`, and a CI workflow (fmt, clippy,
  tests, docs, wasm32 build, MSRV check, package dry run).

### Fixed

- `parquet::scan_footer` no longer panics on a row group that repeats its
  column list with more than 512 columns in total.

### Changed

- Lints: `clippy::all` and `clippy::pedantic` denied, `unsafe_code`
  forbidden, `missing_docs` and panic/print restriction lints denied in
  library code.
- Decoder state lives in explicit enums (level framing, RLE runs, delta and
  Snappy phases, page stages) instead of optional fields; one varint
  implementation replaces three. Encoded output is byte-for-byte unchanged.
- The DuckDB and local-corpus tests are opt-in through the `DUCKDB` and
  `PARQUET_DATA_DIR` environment variables instead of fixed local paths.
- `DELTA-CHANGELOG.md` and `PAGE-CHANGELOG.md` are folded into the README.

## [0.2.0]

Internal version consumed by path: Thrift Compact codec, footer and page
header visitors, streaming page assembly with raw Snappy and CRC-32, value
decoders for PLAIN, RLE, dictionary and delta encodings, and the Parquet
encoder with chunk statistics.
