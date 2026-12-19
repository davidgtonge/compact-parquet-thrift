// Tests build small fixtures with literal casts, compare decoded floats
// exactly, and spell out long scenarios.
#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::float_cmp,
    clippy::match_wildcard_for_single_variants,
    clippy::too_many_lines
)]

use compact_parquet_thrift::parquet::{footer_range, scan_footer, scan_footer_with};
use compact_parquet_thrift::{Error, Reader, SliceSink, WireType, Writer};

fn inspect(bytes: &[u8], expected_rows: i64, expected_columns: u64) {
    assert_eq!(&bytes[..4], b"PAR1");
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer_range(bytes.len() as u64, tail).unwrap();
    let metadata = &bytes[range.start as usize..range.end as usize];
    let mut visited = 0;
    let summary = scan_footer(metadata, |column| {
        assert_eq!(column.row_group, 0);
        assert_eq!(u64::from(column.index), visited);
        assert!(column.compressed_size.unwrap() >= 0);
        assert!(column.data_page_offset.unwrap() >= 4);
        assert!(column.codec.is_some());
        assert!(column.encodings.is_some_and(|set| set != 0));
        visited += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(summary.num_rows, Some(expected_rows));
    assert_eq!(summary.row_groups, 1);
    assert_eq!(summary.columns, expected_columns);
    assert_eq!(visited, expected_columns);
}

#[test]
fn genuine_flat_and_list_parquet_file() {
    inspect(
        include_bytes!("fixtures/list_field_values_file.parquet"),
        5,
        7,
    );
}

#[test]
fn genuine_nested_parquet_file() {
    inspect(
        include_bytes!("fixtures/list_nested_struct_file.parquet"),
        3,
        7,
    );
}

/// The metadata of a file of `bytes`.
fn metadata_of(bytes: &[u8]) -> &[u8] {
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer_range(bytes.len() as u64, tail).unwrap();
    &bytes[range.start as usize..range.end as usize]
}

/// The schema element counts are DuckDB's (`parquet_schema`).
#[test]
fn scan_footer_with_reads_a_genuine_files_schema_in_the_same_walk() {
    for (bytes, elements) in [
        (
            &include_bytes!("fixtures/list_field_values_file.parquet")[..],
            18,
        ),
        (
            &include_bytes!("fixtures/list_nested_struct_file.parquet")[..],
            14,
        ),
    ] {
        let metadata = metadata_of(bytes);
        let (mut plain, mut with) = (Vec::new(), Vec::new());
        let summary = scan_footer(metadata, |column| {
            plain.push(column);
            Ok(())
        })
        .unwrap();
        let mut schema = None;
        let summary_with = scan_footer_with(
            metadata,
            |column| {
                with.push(column);
                Ok(())
            },
            |field, value| {
                if field.id == 2 {
                    let list = Reader::new(value).list_header()?;
                    assert_eq!(list.element, WireType::Struct);
                    schema = Some(list.len);
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(summary_with, summary);
        assert_eq!(with, plain);
        assert_eq!(schema, Some(elements));
    }
}

#[test]
fn scan_footer_with_hands_over_each_field_it_does_not_read_whole() {
    let mut output = vec![0u8; 1024];
    let written = {
        let mut w = Writer::new(SliceSink::new(&mut output));
        w.structure(|w| {
            w.field_i32(1, 2)?;
            w.field_header(2, WireType::List)?;
            w.list_header(WireType::Struct, 2)?;
            w.structure(|w| w.field_binary(4, b"root"))?;
            w.structure(|w| w.field_binary(4, b"id"))?;
            w.field_i64(3, 10)?;
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, 0)?;
            w.field_binary(6, b"writer 1.0")?;
            w.field_bool(20, true)
        })
        .unwrap();
        w.into_inner().len()
    };
    let metadata = &output[..written];
    let mut fields = Vec::new();
    let summary = scan_footer_with(
        metadata,
        |_| Ok(()),
        |field, value| {
            fields.push((field.id, field.kind, value));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!((summary.version, summary.num_rows), (Some(2), Some(10)));
    let ids: Vec<_> = fields.iter().map(|&(id, _, _)| id).collect();
    assert_eq!(ids, [2, 6, 20]);
    let mut schema = Reader::new(fields[0].2);
    assert_eq!(schema.list_header().unwrap().len, 2);
    for name in ["root", "id"] {
        let mut element = schema.structure().unwrap();
        let field = element.next_field().unwrap().unwrap();
        assert_eq!((field.id, element.string().unwrap()), (4, name));
        assert!(element.next_field().unwrap().is_none());
    }
    assert_eq!(schema.remaining(), 0);
    assert_eq!(Reader::new(fields[1].2).string(), Ok("writer 1.0"));
    assert_eq!((fields[2].1, fields[2].2), (WireType::BoolTrue, &[][..]));

    let stopped = scan_footer_with(
        metadata,
        |_| panic!("the scan stops at the schema, before the row groups"),
        |field, _| match field.id {
            2 => Err(Error::UnexpectedStop),
            _ => Ok(()),
        },
    );
    assert_eq!(stopped, Err(Error::UnexpectedStop));
}

#[test]
fn trailer_bounds_are_validated() {
    assert!(footer_range(4, b"\x00\x00\x00\x00PAR1").is_err());
    assert!(footer_range(30, b"\x00\x00\x00\x00FAIL").is_err());
    assert!(footer_range(16, b"\xff\xff\xff\xffPAR1").is_err());
}

#[test]
fn page_header_exposes_v1_and_dictionary_encodings() {
    use compact_parquet_thrift::{SliceSink, Writer};
    let mut output = [0u8; 128];
    let mut w = Writer::new(SliceSink::new(&mut output));
    w.structure(|w| {
        w.field_i32(1, 0)?; // DATA_PAGE
        w.field_i32(2, 64)?;
        w.field_i32(3, 44)?;
        w.field_struct(5, |w| {
            w.field_i32(1, 15)?;
            w.field_i32(2, 8)?; // RLE_DICTIONARY
            w.field_i32(3, 3)?; // RLE
            w.field_i32(4, 3)?; // RLE
            Ok(())
        })
    })
    .unwrap();
    let written = w.into_inner();
    let (head, len) = compact_parquet_thrift::parquet::page_header(written.as_written()).unwrap();
    assert_eq!(len, written.as_written().len());
    assert_eq!(head.data_v1_num_values, Some(15));
    assert_eq!(head.data_v1_encoding, Some(8));
    assert_eq!(head.data_v1_definition_encoding, Some(3));
    assert_eq!(head.data_v1_repetition_encoding, Some(3));
}

#[test]
fn scan_footer_emits_512_columns_inline() {
    assert_scanned_row_group(512, false);
}

#[test]
fn scan_footer_emits_more_than_512_columns_with_row_group_rows() {
    assert_scanned_row_group(600, false);
}

#[test]
fn scan_footer_attaches_num_rows_written_before_columns() {
    assert_scanned_row_group(3, true);
}

#[test]
fn scan_footer_wide_row_group_with_num_rows_first() {
    assert_scanned_row_group(600, true);
}

/// Every chunk is read into a buffer the scan reuses across row groups: a bare chunk after a
/// full one must not keep any of the full one's fields, in narrow and in wide row groups.
#[test]
fn scan_footer_starts_each_chunk_afresh() {
    use compact_parquet_thrift::parquet::ColumnChunkInfo;
    let full = |row_group, index| ColumnChunkInfo {
        row_group,
        index,
        external_file: Some(b"elsewhere".as_slice()),
        flat_name: Some(b"n".as_slice()),
        physical_type: Some(2),
        codec: Some(1),
        encodings: Some(1 << 8),
        data_page_encodings: Some(1),
        num_values: Some(7),
        file_offset: Some(300),
        data_page_offset: Some(200),
        dictionary_page_offset: Some(100),
        compressed_size: Some(150),
        uncompressed_size: Some(250),
        offset_index_offset: Some(400),
        column_index_offset: Some(500),
        bloom_filter_offset: Some(600),
        row_group_rows: Some(7),
        min: Some(b"a".as_slice()),
        max: Some(b"z".as_slice()),
        min_value: Some(b"b".as_slice()),
        max_value: Some(b"y".as_slice()),
        null_count: Some(2),
        distinct_count: Some(3),
    };
    let bare = |row_group, index| ColumnChunkInfo {
        row_group,
        index,
        physical_type: Some(1),
        codec: Some(0),
        row_group_rows: Some(9),
        ..ColumnChunkInfo::default()
    };
    for columns in [3, 600] {
        let metadata = write_full_then_bare_row_groups(columns);
        let mut seen = Vec::new();
        scan_footer(&metadata, |column| {
            seen.push(column);
            Ok(())
        })
        .unwrap();
        let expected: Vec<_> = (0..columns)
            .map(|index| full(0, index))
            .chain((0..columns).map(|index| bare(1, index)))
            .collect();
        assert_eq!(seen, expected, "{columns} columns");
    }
}

/// Two row groups of `columns` chunks: the first's chunks have every field the scan reads,
/// the second's only a type and a codec.
fn write_full_then_bare_row_groups(columns: u32) -> Vec<u8> {
    let mut output = vec![0u8; 256 * 1024];
    let written = {
        let mut w = Writer::new(SliceSink::new(&mut output));
        w.structure(|w| {
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, 2)?;
            w.structure(|w| {
                w.field_header(1, WireType::List)?;
                w.list_header(WireType::Struct, columns)?;
                for _ in 0..columns {
                    w.structure(|w| {
                        w.field_binary(1, b"elsewhere")?;
                        w.field_i64(2, 300)?;
                        w.field_struct(3, |w| {
                            w.field_i32(1, 2)?;
                            w.field_header(2, WireType::List)?;
                            w.list_header(WireType::I32, 1)?;
                            w.i32(8)?;
                            w.field_header(3, WireType::List)?;
                            w.list_header(WireType::Binary, 1)?;
                            w.binary(b"n")?;
                            w.field_i32(4, 1)?;
                            w.field_i64(5, 7)?;
                            w.field_i64(6, 250)?;
                            w.field_i64(7, 150)?;
                            w.field_i64(9, 200)?;
                            w.field_i64(11, 100)?;
                            w.field_struct(12, |w| {
                                w.field_binary(1, b"z")?;
                                w.field_binary(2, b"a")?;
                                w.field_i64(3, 2)?;
                                w.field_i64(4, 3)?;
                                w.field_binary(5, b"y")?;
                                w.field_binary(6, b"b")
                            })?;
                            w.field_header(13, WireType::List)?;
                            w.list_header(WireType::Struct, 1)?;
                            w.structure(|w| {
                                w.field_i32(1, 0)?;
                                w.field_i32(2, 0)?;
                                w.field_i32(3, 1)
                            })?;
                            w.field_i64(14, 600)
                        })?;
                        w.field_i64(4, 400)?;
                        w.field_i64(6, 500)
                    })?;
                }
                w.field_i64(3, 7)
            })?;
            w.structure(|w| {
                w.field_header(1, WireType::List)?;
                w.list_header(WireType::Struct, columns)?;
                for _ in 0..columns {
                    w.structure(|w| {
                        w.field_struct(3, |w| {
                            w.field_i32(1, 1)?;
                            w.field_i32(4, 0)
                        })
                    })?;
                }
                w.field_i64(3, 9)
            })
        })
        .unwrap();
        w.into_inner().len()
    };
    output.truncate(written);
    output
}

#[test]
fn scan_footer_gives_a_chunks_encodings_as_a_set() {
    let scan = |codes: Option<&[i32]>| {
        let metadata = write_encodings_metadata(codes);
        let mut encodings = None;
        scan_footer(&metadata, |column| {
            encodings = Some(column.encodings);
            Ok(())
        })
        .unwrap();
        encodings.unwrap()
    };
    assert_eq!(scan(None), None);
    assert_eq!(scan(Some(&[])), Some(0));
    // PLAIN, RLE_DICTIONARY and DELTA_BYTE_ARRAY, one twice; then codes past the set's bits.
    assert_eq!(scan(Some(&[0, 8, 7, 8])), Some(1 | 1 << 7 | 1 << 8));
    assert_eq!(scan(Some(&[62])), Some(1 << 62));
    assert_eq!(scan(Some(&[63, -1, i32::MAX])), Some(1 << 63));
    assert_eq!(scan(Some(&[2, 100])), Some(1 << 2 | 1 << 63));
}

#[test]
fn scan_footer_gives_the_encodings_of_data_pages_from_their_stats() {
    let scan = |stats: Option<&[(i32, i32, i32)]>| {
        let metadata = write_metadata(None, stats);
        let mut encodings = None;
        scan_footer(&metadata, |column| {
            encodings = Some(column.data_page_encodings);
            Ok(())
        })
        .unwrap();
        encodings.unwrap()
    };
    assert_eq!(scan(None), None);
    assert_eq!(scan(Some(&[])), Some(0));
    // (page type, encoding, count): the dictionary page (type 2) and counts of 0 do not count;
    // V1 (0) and V2 (3) data pages do.
    let stats = [(2, 0, 1), (0, 8, 4), (3, 7, 1), (0, 0, 0), (1, 6, 1)];
    assert_eq!(scan(Some(&stats)), Some(1 << 7 | 1 << 8));
    assert_eq!(scan(Some(&[(0, 0, 3), (0, 99, 1)])), Some(1 | 1 << 63));
}

/// Metadata of one chunk, its `encodings` field written with `codes` if given.
fn write_encodings_metadata(codes: Option<&[i32]>) -> Vec<u8> {
    write_metadata(codes, None)
}

/// Metadata of one chunk, with its `encodings` and `encoding_stats` (page type, encoding,
/// count) if given.
fn write_metadata(codes: Option<&[i32]>, stats: Option<&[(i32, i32, i32)]>) -> Vec<u8> {
    let mut output = vec![0u8; 1024];
    let written = {
        let mut w = Writer::new(SliceSink::new(&mut output));
        w.structure(|w| {
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, 1)?;
            w.structure(|w| {
                w.field_header(1, WireType::List)?;
                w.list_header(WireType::Struct, 1)?;
                w.structure(|w| {
                    w.field_struct(3, |w| {
                        w.field_i32(1, 1)?;
                        if let Some(codes) = codes {
                            w.field_header(2, WireType::List)?;
                            w.list_header(WireType::I32, codes.len() as u32)?;
                            for &code in codes {
                                w.i32(code)?;
                            }
                        }
                        w.field_i32(4, 0)?;
                        if let Some(stats) = stats {
                            w.field_header(13, WireType::List)?;
                            w.list_header(WireType::Struct, stats.len() as u32)?;
                            for &(page_type, encoding, count) in stats {
                                w.structure(|w| {
                                    w.field_i32(1, page_type)?;
                                    w.field_i32(2, encoding)?;
                                    w.field_i32(3, count)
                                })?;
                            }
                        }
                        Ok(())
                    })
                })
            })
        })
        .unwrap();
        w.into_inner().len()
    };
    output.truncate(written);
    output
}

fn assert_scanned_row_group(columns: u32, rows_before_columns: bool) {
    let metadata = write_row_group_metadata(columns, rows_before_columns);
    let mut visited = 0u64;
    let summary = scan_footer(&metadata, |column| {
        assert_eq!(column.row_group, 0);
        assert_eq!(u64::from(column.index), visited);
        assert_eq!(column.row_group_rows, Some(10));
        assert_eq!(column.data_page_offset, Some(4));
        visited += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(summary.num_rows, Some(10));
    assert_eq!(summary.row_groups, 1);
    assert_eq!(summary.columns, u64::from(columns));
    assert_eq!(visited, u64::from(columns));
}

fn write_row_group_metadata(columns: u32, rows_before_columns: bool) -> Vec<u8> {
    let mut output = vec![0u8; 128 * 1024];
    let written = {
        let mut w = Writer::new(SliceSink::new(&mut output));
        w.structure(|w| {
            w.field_i32(1, 1)?;
            w.field_i64(3, 10)?;
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, 1)?;
            w.structure(|w| {
                if rows_before_columns {
                    w.field_i64(3, 10)?;
                }
                w.field_header(1, WireType::List)?;
                w.list_header(WireType::Struct, columns)?;
                for _ in 0..columns {
                    w.structure(|w| {
                        w.field_i64(2, 4)?;
                        w.field_struct(3, |w| {
                            w.field_i32(1, 1)?;
                            w.field_i32(4, 0)?;
                            w.field_i64(5, 10)?;
                            w.field_i64(6, 40)?;
                            w.field_i64(7, 40)?;
                            w.field_i64(9, 4)
                        })
                    })?;
                }
                if !rows_before_columns {
                    w.field_i64(3, 10)?;
                }
                Ok(())
            })
        })
        .unwrap();
        w.into_inner().len()
    };
    output.truncate(written);
    output
}

#[test]
fn dictionary_page_header_exposes_physical_value_encoding() {
    use compact_parquet_thrift::{SliceSink, Writer};
    let mut output = [0u8; 64];
    let mut w = Writer::new(SliceSink::new(&mut output));
    w.structure(|w| {
        w.field_i32(1, 2)?; // DICTIONARY_PAGE
        w.field_i32(2, 24)?;
        w.field_i32(3, 24)?;
        w.field_struct(7, |w| {
            w.field_i32(1, 3)?;
            w.field_i32(2, 0) // PLAIN
        })
    })
    .unwrap();
    let written = w.into_inner();
    let (head, _) = compact_parquet_thrift::parquet::page_header(written.as_written()).unwrap();
    assert_eq!(head.dictionary_num_values, Some(3));
    assert_eq!(head.dictionary_encoding, Some(0));
}
