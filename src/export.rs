//! Write one self-contained Parquet partition from a single SQLite read snapshot.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray, new_null_array,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};
use rusqlite::{Connection, Rows, Statement, Transaction, params};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::db::gbfs_time_ms;

const WRITER_MEMORY_TARGET: usize = 4 * 1024 * 1024;

pub(crate) struct Part {
    pub name: String,
    pub rows: u64,
}

/// The caller owns the empty staging directory and publishes only after success.
pub(crate) fn write_day(
    conn: &mut Connection,
    system: &str,
    start: i64,
    end: i64,
    through_id: i64,
    dir: &Path,
) -> Result<Vec<Part>> {
    let tx = conn.transaction()?;
    let mut observation_query = tx.prepare(
        "SELECT id, system, feed, language, url, observed_at_ms, source_at_ms, ttl, version,
                envelope_json, payload_id, http_status
         FROM observations WHERE system = ?1 AND observed_at_ms >= ?2 AND observed_at_ms < ?3 AND id <= ?4
         ORDER BY observed_at_ms, id",
    )?;
    let mut rows = observation_query.query(params![system, start, end, through_id])?;
    let Some(row) = rows.next()? else {
        return Ok(Vec::new());
    };
    let mut observations = Table::<Observation>::create(dir)?;
    observations.push(Observation::from_row(row)?)?;
    while let Some(row) = rows.next()? {
        observations.push(Observation::from_row(row)?)?;
    }
    let observation_part = observations.finish()?;
    drop(rows);
    drop(observation_query);

    // The temporary index can spill to disk. Its size grows with unique records,
    // while resident data buffers are bounded by the current payload and batches.
    tx.execute_batch(
        "CREATE TEMP TABLE export_record_ids (
           digest BLOB PRIMARY KEY, record_id INTEGER NOT NULL
         ) WITHOUT ROWID",
    )?;
    let tables = write_payloads(&tx, system, start, end, through_id, dir)?;
    tx.execute_batch("DROP TABLE temp.export_record_ids")?;
    tx.commit()?;
    Ok(vec![observation_part, tables.0, tables.1, tables.2])
}

fn write_payloads(
    tx: &Transaction<'_>,
    system: &str,
    start: i64,
    end: i64,
    through_id: i64,
    dir: &Path,
) -> Result<(Part, Part, Part)> {
    let mut query = tx.prepare(
        "SELECT p.id, lower(hex(p.hash)), p.data_zstd FROM payloads AS p
         WHERE p.id IN (
             SELECT payload_id FROM observations
             WHERE system = ?1 AND observed_at_ms >= ?2 AND observed_at_ms < ?3 AND id <= ?4
         ) ORDER BY p.id",
    )?;
    let rows = query.query(params![system, start, end, through_id])?;
    let mut payloads = Table::<Payload>::create(dir)?;
    let mut collections = Collections {
        insert: tx.prepare(
            "INSERT INTO temp.export_record_ids(digest,record_id) VALUES (?1,?2)
                            ON CONFLICT(digest) DO NOTHING",
        )?,
        lookup: tx.prepare("SELECT record_id FROM temp.export_record_ids WHERE digest = ?1")?,
        members: Table::create(dir)?,
        records: Table::create(dir)?,
    };
    write_payload_rows(rows, &mut payloads, &mut collections)?;
    Ok((
        payloads.finish()?,
        collections.members.finish()?,
        collections.records.finish()?,
    ))
}

fn write_payload_rows(
    mut rows: Rows<'_>,
    payloads: &mut Table<Payload>,
    collections: &mut Collections<'_>,
) -> Result<()> {
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let hash: String = row.get(1)?;
        let compressed = row.get_ref(2)?.as_blob()?;
        let data = zstd::stream::decode_all(compressed)
            .with_context(|| format!("decompressing payload {id}"))?;
        ensure!(
            hex::encode(Sha256::digest(&data)) == hash,
            "data checksum mismatch for payload {id}"
        );
        let mut template: Value = serde_json::from_slice(&data)
            .with_context(|| format!("reading JSON for payload {id}"))?;
        drop(data);
        match &mut template {
            Value::Object(fields) => {
                for (name, value) in fields {
                    if let Value::Array(items) = value {
                        collections.write(id, Some(name), std::mem::take(items))?;
                    }
                }
            }
            Value::Array(items) => collections.write(id, None, std::mem::take(items))?,
            _ => {}
        }
        payloads.push(Payload {
            id,
            hash,
            template: serde_json::to_string(&template)?,
        })?;
    }
    Ok(())
}

struct Collections<'db> {
    insert: Statement<'db>,
    lookup: Statement<'db>,
    members: Table<Member>,
    records: Table<Record>,
}

impl Collections<'_> {
    fn write(
        &mut self,
        payload_id: i64,
        collection: Option<&str>,
        items: Vec<Value>,
    ) -> Result<()> {
        for (ordinal, value) in items.into_iter().enumerate() {
            let json = serde_json::to_string(&value)?;
            let digest = Sha256::digest(json.as_bytes());
            let next_id = i64::try_from(self.records.rows + 1)?;
            let added = self.insert.execute(params![digest.as_slice(), next_id])?;
            let record_id = if added == 1 {
                self.records.push(Record {
                    id: next_id,
                    value,
                    json,
                })?;
                next_id
            } else {
                self.lookup.query_row([digest.as_slice()], |r| r.get(0))?
            };
            self.members.push(Member {
                payload_id,
                collection: collection.map(str::to_owned),
                ordinal: i64::try_from(ordinal)?,
                record_id,
            })?;
        }
        Ok(())
    }
}

fn writer_properties(level: i32) -> Result<WriterProperties> {
    let mut properties = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(level)?))
        .set_max_row_group_bytes(Some(2 * 1024 * 1024))
        .set_max_row_group_row_count(Some(100_000));
    for column in ["ordinal", "record_id", "observation_id"] {
        properties = properties
            .set_column_dictionary_enabled(column.into(), false)
            .set_column_encoding(column.into(), Encoding::DELTA_BINARY_PACKED);
    }
    // Already unique by construction. Avoid rebuilding a string dictionary.
    Ok(properties
        .set_column_dictionary_enabled("record_json".into(), false)
        .build())
}

/// Pack the logical tables into one download. Each row group contains a single
/// row kind, so queries can skip groups for tables they do not use.
pub(crate) fn pack_day(dir: &Path, parts: &[Part]) -> Result<Part> {
    let mut inputs = Vec::with_capacity(parts.len());
    let mut fields = vec![Field::new("row_kind", DataType::Utf8, false)];
    for part in parts {
        let kind = part
            .name
            .strip_suffix(".parquet")
            .context("invalid staged filename")?;
        let file = File::open(dir.join(&part.name))?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?;
        for field in reader.schema().fields() {
            if let Some(existing) = fields.iter().find(|f| f.name() == field.name()) {
                ensure!(
                    existing.data_type() == field.data_type(),
                    "incompatible column {}",
                    field.name()
                );
            } else {
                fields.push(field.as_ref().clone().with_nullable(true));
            }
        }
        inputs.push((kind, part.rows, reader));
    }
    let schema = Arc::new(Schema::new(fields));
    let file = File::create_new(dir.join("archive.parquet"))?;
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(writer_properties(6)?))?;
    let mut total = 0;
    for (kind, expected, reader) in inputs {
        let indexes: Vec<_> = schema
            .fields()
            .iter()
            .skip(1)
            .map(|f| {
                reader
                    .schema()
                    .column_with_name(f.name())
                    .map(|(index, _)| index)
            })
            .collect();
        let mut written = 0;
        for batch in reader.with_batch_size(1024).build()? {
            let batch = batch?;
            let n = batch.num_rows();
            let kinds = StringArray::from_iter_values(std::iter::repeat_n(kind, n));
            let mut columns: Vec<ArrayRef> = vec![Arc::new(kinds)];
            for (field, index) in schema.fields().iter().skip(1).zip(&indexes) {
                columns.push(match index {
                    Some(i) => Arc::clone(batch.column(*i)),
                    None => new_null_array(field.data_type(), n),
                });
            }
            writer.write(&RecordBatch::try_new(schema.clone(), columns)?)?;
            if writer.memory_size() >= WRITER_MEMORY_TARGET {
                writer.flush()?;
            }
            written += u64::try_from(n)?;
        }
        ensure!(
            written == expected,
            "{kind} row count changed while packing"
        );
        writer.flush()?;
        total += written;
    }
    writer.close().context("finishing archive.parquet")?;
    Ok(Part {
        name: "archive.parquet".into(),
        rows: total,
    })
}

trait ParquetRow: Sized {
    const TABLE: &'static str;
    fn batch(rows: &[Self]) -> Result<RecordBatch>;
    fn variable_bytes(&self) -> usize;
}

struct Table<T> {
    writer: ArrowWriter<File>,
    pending: Vec<T>,
    pending_bytes: usize,
    rows: u64,
}

impl<T: ParquetRow> Table<T> {
    fn create(dir: &Path) -> Result<Self> {
        let path = dir.join(format!("{}.parquet", T::TABLE));
        let file =
            File::create_new(&path).with_context(|| format!("creating {}", path.display()))?;
        let writer =
            ArrowWriter::try_new(file, T::batch(&[])?.schema(), Some(writer_properties(1)?))?;
        Ok(Self {
            writer,
            pending: Vec::new(),
            pending_bytes: 0,
            rows: 0,
        })
    }

    fn push(&mut self, row: T) -> Result<()> {
        self.pending_bytes += row.variable_bytes();
        self.pending.push(row);
        self.rows += 1;
        if self.pending.len() >= 512 || self.pending_bytes >= 512 * 1024 {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if !self.pending.is_empty() {
            self.writer.write(&T::batch(&self.pending)?)?;
            self.pending.clear();
            self.pending_bytes = 0;
            if self.writer.memory_size() >= WRITER_MEMORY_TARGET {
                self.writer.flush()?;
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Part> {
        self.flush()?;
        self.writer
            .close()
            .with_context(|| format!("finishing {}.parquet", T::TABLE))?;
        Ok(Part {
            name: format!("{}.parquet", T::TABLE),
            rows: self.rows,
        })
    }
}

fn integer<T>(rows: &[T], f: impl Fn(&T) -> i64) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(rows.iter().map(f)))
}

fn text<T>(rows: &[T], f: impl Fn(&T) -> Option<&str>) -> ArrayRef {
    Arc::new(rows.iter().map(f).collect::<StringArray>())
}

fn timestamp<T>(rows: &[T], f: impl Fn(&T) -> Option<i64>) -> ArrayRef {
    Arc::new(
        rows.iter()
            .map(f)
            .collect::<TimestampMillisecondArray>()
            .with_timezone_utc(),
    )
}

struct Observation {
    id: i64,
    system: String,
    feed: String,
    language: String,
    url: String,
    observed_at: i64,
    source_at: Option<i64>,
    ttl: Option<i64>,
    version: Option<String>,
    envelope: String,
    payload_id: i64,
    http_status: i64,
}

impl Observation {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            system: row.get(1)?,
            feed: row.get(2)?,
            language: row.get(3)?,
            url: row.get(4)?,
            observed_at: row.get(5)?,
            source_at: row.get(6)?,
            ttl: row.get(7)?,
            version: row.get(8)?,
            envelope: row.get(9)?,
            payload_id: row.get(10)?,
            http_status: row.get(11)?,
        })
    }
}
impl ParquetRow for Observation {
    const TABLE: &'static str = "observations";
    fn variable_bytes(&self) -> usize {
        self.envelope.len()
            + self.url.len()
            + self.system.len()
            + self.feed.len()
            + self.language.len()
            + self.version.as_ref().map_or(0, String::len)
    }
    fn batch(r: &[Self]) -> Result<RecordBatch> {
        Ok(RecordBatch::try_from_iter_with_nullable([
            ("observation_id", integer(r, |x| x.id), false),
            ("system", text(r, |x| Some(&x.system)), false),
            ("feed", text(r, |x| Some(&x.feed)), false),
            ("language", text(r, |x| Some(&x.language)), false),
            ("url", text(r, |x| Some(&x.url)), false),
            ("observed_at", timestamp(r, |x| Some(x.observed_at)), false),
            ("source_at", timestamp(r, |x| x.source_at), true),
            (
                "ttl",
                Arc::new(r.iter().map(|x| x.ttl).collect::<Int64Array>()),
                true,
            ),
            ("version", text(r, |x| x.version.as_deref()), true),
            ("envelope_json", text(r, |x| Some(&x.envelope)), false),
            ("payload_id", integer(r, |x| x.payload_id), false),
            ("http_status", integer(r, |x| x.http_status), false),
        ])?)
    }
}

struct Payload {
    id: i64,
    hash: String,
    template: String,
}

impl ParquetRow for Payload {
    const TABLE: &'static str = "payloads";
    fn variable_bytes(&self) -> usize {
        self.hash.len() + self.template.len()
    }
    fn batch(r: &[Self]) -> Result<RecordBatch> {
        Ok(RecordBatch::try_from_iter_with_nullable([
            ("payload_id", integer(r, |x| x.id), false),
            ("data_sha256", text(r, |x| Some(&x.hash)), false),
            ("data_template_json", text(r, |x| Some(&x.template)), false),
        ])?)
    }
}

struct Member {
    payload_id: i64,
    collection: Option<String>,
    ordinal: i64,
    record_id: i64,
}

impl ParquetRow for Member {
    const TABLE: &'static str = "members";
    fn variable_bytes(&self) -> usize {
        self.collection.as_ref().map_or(0, String::len)
    }
    fn batch(r: &[Self]) -> Result<RecordBatch> {
        Ok(RecordBatch::try_from_iter_with_nullable([
            ("payload_id", integer(r, |x| x.payload_id), false),
            ("collection", text(r, |x| x.collection.as_deref()), true),
            ("ordinal", integer(r, |x| x.ordinal), false),
            ("record_id", integer(r, |x| x.record_id), false),
        ])?)
    }
}

struct Record {
    id: i64,
    value: Value,
    json: String,
}

fn flag(value: &Value) -> Option<bool> {
    value.as_bool().or_else(|| match value.as_i64() {
        Some(0) => Some(false),
        Some(1) => Some(true),
        _ => None,
    })
}

impl ParquetRow for Record {
    const TABLE: &'static str = "records";
    fn variable_bytes(&self) -> usize {
        self.json.len()
    }
    fn batch(r: &[Self]) -> Result<RecordBatch> {
        let mut columns = vec![
            ("record_id", integer(r, |x| x.id), false),
            ("record_json", text(r, |x| Some(&x.json)), false),
            (
                "station_id",
                text(r, |x| x.value["station_id"].as_str()),
                true,
            ),
            (
                "vehicle_id",
                text(r, |x| {
                    x.value["vehicle_id"]
                        .as_str()
                        .or_else(|| x.value["bike_id"].as_str())
                }),
                true,
            ),
            (
                "vehicle_type_id",
                text(r, |x| x.value["vehicle_type_id"].as_str()),
                true,
            ),
            (
                "last_reported",
                timestamp(r, |x| gbfs_time_ms(&x.value["last_reported"])),
                true,
            ),
        ];
        for (name, legacy) in [
            ("num_vehicles_available", "num_bikes_available"),
            ("num_vehicles_disabled", "num_bikes_disabled"),
            ("num_docks_available", "num_docks_available"),
            ("num_docks_disabled", "num_docks_disabled"),
            ("capacity", "capacity"),
        ] {
            let values = r.iter().map(|x| {
                x.value
                    .get(name)
                    .or_else(|| x.value.get(legacy))
                    .and_then(Value::as_i64)
            });
            columns.push((name, Arc::new(values.collect::<Int64Array>()), true));
        }
        for name in ["lat", "lon", "current_range_meters"] {
            let values = r
                .iter()
                .map(|x| x.value[name].as_f64().filter(|v| v.is_finite()));
            columns.push((name, Arc::new(values.collect::<Float64Array>()), true));
        }
        for name in [
            "is_installed",
            "is_renting",
            "is_returning",
            "is_reserved",
            "is_disabled",
        ] {
            let values = r.iter().map(|x| flag(&x.value[name]));
            columns.push((name, Arc::new(values.collect::<BooleanArray>()), true));
        }
        Ok(RecordBatch::try_from_iter_with_nullable(columns)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{self, Body, Endpoint, Fetch};
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::{Field, Row, RowAccessor};
    use serde_json::json;
    use std::collections::HashMap;

    fn read_table<T: ParquetRow>(dir: &Path) -> Result<Vec<Row>> {
        let reader = SerializedFileReader::new(File::open(dir.join("archive.parquet"))?)?;
        let projection = T::batch(&[])?.schema();
        let mut result = Vec::new();
        for row in reader.get_row_iter(None)? {
            let row = row?;
            if row.get_string(0)? != T::TABLE {
                continue;
            }
            let columns = row.into_columns().into_iter().collect::<HashMap<_, _>>();
            let fields = projection
                .fields()
                .iter()
                .map(|f| (f.name().clone(), columns[f.name()].clone()))
                .collect();
            result.push(Row::new(fields));
        }
        Ok(result)
    }

    #[test]
    fn parquet_reconstructs_snapshots_and_shares_repeated_records() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut conn = db::open(Path::new(":memory:"))?;
        db::register(&conn, "example", "https://example.org/gbfs.json")?;
        let endpoint = Endpoint {
            system: "example",
            feed: "station_status",
            language: "en",
            url: "https://example.org/status",
        };
        let station =
            json!({"station_id":"007", "num_bikes_available":3, "is_renting":1, "extra":[3,null]});
        let precise: Value = serde_json::from_str("987654321987654321987654321987654321")?;
        let data = [
            json!({"stations":[station, station], "extra":[precise, true], "nested":{"values":[5]}}),
            json!({"stations":[], "extra":[true, precise], "nested":{"values":[5]}}),
            json!([null, station, 42]),
        ];
        let envelope = json!({"version":"2.3","ttl":0,"last_updated":1, "unknown":true});
        let times = [-1, 1, 2, 3, 4, 86_400_000, 5];
        let source_index = [0, 0, 1, 2, 0, 0, 2];
        for (observed_at_ms, i) in times.into_iter().zip(source_index) {
            endpoint.record(
                &mut conn,
                Fetch {
                    body: Body::Document {
                        data: &data[i],
                        envelope: &envelope,
                    },
                    observed_at_ms,
                    url: endpoint.url,
                    status: 200,
                    etag: None,
                    modified: None,
                },
            )?;
        }
        let parts = write_day(&mut conn, "example", 0, 86_400_000, 6, dir.path())?;
        assert_eq!(
            parts.iter().map(|p| p.rows).collect::<Vec<_>>(),
            [4, 3, 9, 5]
        );

        let packed = pack_day(dir.path(), &parts)?;
        assert_eq!(packed.rows, 21);
        let mut records = HashMap::new();
        for row in read_table::<Record>(dir.path())? {
            let value: Value = serde_json::from_str(row.get_string(1)?)?;
            if value == station {
                assert_eq!(row.get_string(2)?, "007");
                assert_eq!(row.get_long(6)?, 3);
                assert!(row.get_bool(15)?);
            }
            records.insert(row.get_long(0)?, value);
        }
        let mut payloads = HashMap::new();
        for row in read_table::<Payload>(dir.path())? {
            let value: Value = serde_json::from_str(row.get_string(2)?)?;
            payloads.insert(row.get_long(0)?, value);
        }
        for row in read_table::<Member>(dir.path())? {
            let payload = payloads.get_mut(&row.get_long(0)?).unwrap();
            let array = match row.get_column_iter().nth(1).unwrap().1 {
                Field::Null => payload,
                Field::Str(key) => &mut payload[key],
                other => panic!("unexpected collection {other:?}"),
            }
            .as_array_mut()
            .unwrap();
            assert_eq!(array.len(), usize::try_from(row.get_long(2)?)?);
            array.push(records[&row.get_long(3)?].clone());
        }
        for (row, i) in read_table::<Observation>(dir.path())?
            .into_iter()
            .zip([0, 1, 2, 0])
        {
            assert_eq!(payloads[&row.get_long(10)?], data[i]);
            assert_eq!(serde_json::from_str::<Value>(row.get_string(9)?)?, envelope);
            assert_eq!(row.get_timestamp_millis(6)?, 1000);
        }
        Ok(())
    }

    #[test]
    fn packed_schema_includes_columns_for_empty_collections() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut payloads = Table::<Payload>::create(dir.path())?;
        payloads.push(Payload {
            id: 1,
            hash: "test".into(),
            template: "{\"alerts\":[]}".into(),
        })?;
        let parts = [
            Table::<Observation>::create(dir.path())?.finish()?,
            payloads.finish()?,
            Table::<Member>::create(dir.path())?.finish()?,
            Table::<Record>::create(dir.path())?.finish()?,
        ];
        let part = pack_day(dir.path(), &parts)?;
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(dir.path().join(part.name))?)?;
        assert_eq!(part.rows, 1);
        assert!(
            reader
                .schema()
                .field_with_name("record_json")?
                .is_nullable()
        );
        assert!(reader.schema().field_with_name("ordinal")?.is_nullable());
        assert!(read_table::<Member>(dir.path())?.is_empty());
        assert!(read_table::<Record>(dir.path())?.is_empty());
        Ok(())
    }

    #[test]
    fn empty_day_creates_no_files() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut conn = db::open(Path::new(":memory:"))?;
        let parts = write_day(&mut conn, "empty", 0, 86_400_000, i64::MAX, dir.path())?;
        assert!(parts.is_empty());
        assert!(dir.path().read_dir()?.next().is_none());
        Ok(())
    }
}
