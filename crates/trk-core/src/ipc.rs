//! Arrow IPC framing. LZ4 is pure Rust (`lz4_flex`) so `wasm32` can read every response.

use crate::Result;
use arrow_array::RecordBatch;
use arrow_ipc::{
    CompressionType,
    reader::{FileReader, StreamReader},
    writer::{FileWriter, IpcWriteOptions},
};
use arrow_schema::ArrowError;
use bytes::Bytes;
use std::io::Cursor;

pub const FILE_TYPE: &str = "application/vnd.apache.arrow.file";
pub const STREAM_TYPE: &str = "application/vnd.apache.arrow.stream";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Compression {
    #[default]
    None,
    Lz4,
}

/// `metadata` lands in the IPC footer, e.g. placement epochs for a routing sum.
pub fn write_file(batch: &RecordBatch, compression: Compression, metadata: &[(String, String)]) -> Result<Bytes> {
    let options = IpcWriteOptions::default().try_with_compression(match compression {
        Compression::None => None,
        Compression::Lz4 => Some(CompressionType::LZ4_FRAME),
    })?;
    let mut out = Vec::with_capacity(batch.get_array_memory_size() + 1024);
    let mut w = FileWriter::try_new_with_options(&mut out, &batch.schema(), options)?;
    for (k, v) in metadata {
        w.write_metadata(k, v);
    }
    w.write(batch)?;
    w.finish()?;
    drop(w);
    Ok(out.into())
}

/// Reads a one-batch file as written by [`write_file`], plus its footer metadata.
pub fn read_file(data: &[u8]) -> Result<(RecordBatch, Vec<(String, String)>)> {
    let mut reader = FileReader::try_new(Cursor::new(data), None)?;
    let schema = reader.schema();
    let metadata = reader.custom_metadata().iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    let batch = reader.next().transpose()?.unwrap_or_else(|| RecordBatch::new_empty(schema));
    if reader.next().is_some() {
        return Err(ArrowError::IpcError("expected one record batch".into()).into());
    }
    Ok((batch, metadata))
}

pub fn read_stream(data: &[u8]) -> Result<Vec<RecordBatch>> {
    Ok(StreamReader::try_new(Cursor::new(data), None)?.collect::<Result<_, _>>()?)
}
