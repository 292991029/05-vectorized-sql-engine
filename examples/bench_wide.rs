use parquet::basic::Compression;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::Arc;
use vec_sql::types::parse_date32;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut out_path = PathBuf::from("wide_500k.parquet");
    let mut total_rows: usize = 500_000;
    let mut rg_rows: usize = 50_000;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--out" => {
                i += 1;
                if let Some(p) = args.get(i) {
                    out_path = PathBuf::from(p);
                }
            }
            "--rows" => {
                i += 1;
                if let Some(r) = args.get(i)
                    && let Ok(n) = r.parse::<usize>()
                {
                    total_rows = n;
                }
            }
            "--rg-rows" => {
                i += 1;
                if let Some(r) = args.get(i)
                    && let Ok(n) = r.parse::<usize>()
                {
                    rg_rows = n.max(1);
                }
            }
            _ => {}
        }
        i += 1;
    }
    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }

    let mut fields = String::from(
        "REQUIRED INT64 id;\n\
         REQUIRED INT32 shipdate (DATE);\n\
         REQUIRED FIXED_LEN_BYTE_ARRAY (8) price (DECIMAL(15, 2));\n\
         REQUIRED FIXED_LEN_BYTE_ARRAY (8) discount (DECIMAL(15, 2));\n\
         REQUIRED BYTE_ARRAY region (UTF8);\n",
    );
    for c in 5..20 {
        fields.push_str(&format!("REQUIRED INT64 pad_{c};\n"));
    }
    let schema = Arc::new(parse_message_type(&format!("message wide20 {{\n{fields}}}"))?);
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let mut writer = SerializedFileWriter::new(File::create(&out_path)?, schema, props)?;
    let base_date = parse_date32("1993-01-01")?;
    let regions = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];

    let mut written = 0usize;
    let mut rg_i = 0usize;
    while written < total_rows {
        let count = (total_rows - written).min(rg_rows);
        let mut rg = writer.next_row_group()?;

        // id
        let mut col = rg.next_column()?.ok_or("missing id")?;
        if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
            let v: Vec<i64> = (written..written + count).map(|x| x as i64).collect();
            w.write_batch(&v, None, None)?;
        }
        col.close()?;

        // shipdate partitioned by RowGroup (each RG = ~180 days so range filter prunes cleanly)
        let mut col = rg.next_column()?.ok_or("missing shipdate")?;
        if let ColumnWriter::Int32ColumnWriter(w) = col.untyped() {
            let d0 = base_date + (rg_i as i32) * 180;
            let v: Vec<i32> = (0..count).map(|k| d0 + (k % 180) as i32).collect();
            w.write_batch(&v, None, None)?;
        }
        col.close()?;

        // price
        let mut col = rg.next_column()?.ok_or("missing price")?;
        if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = col.untyped() {
            let v: Vec<FixedLenByteArray> = (written..written + count)
                .map(|k| FixedLenByteArray::from((10000_i64 + ((k * 37) % 50000) as i64).to_be_bytes().to_vec()))
                .collect();
            w.write_batch(&v, None, None)?;
        }
        col.close()?;

        // discount
        let mut col = rg.next_column()?.ok_or("missing discount")?;
        if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = col.untyped() {
            let v: Vec<FixedLenByteArray> = (written..written + count)
                .map(|k| FixedLenByteArray::from(((k % 11) as i64).to_be_bytes().to_vec()))
                .collect();
            w.write_batch(&v, None, None)?;
        }
        col.close()?;

        // region
        let mut col = rg.next_column()?.ok_or("missing region")?;
        if let ColumnWriter::ByteArrayColumnWriter(w) = col.untyped() {
            let v: Vec<ByteArray> = (written..written + count)
                .map(|k| ByteArray::from(regions[k % regions.len()]))
                .collect();
            w.write_batch(&v, None, None)?;
        }
        col.close()?;

        // 15 wide padding columns
        for c in 5..20 {
            let mut col = rg.next_column()?.ok_or("missing pad col")?;
            if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
                let v: Vec<i64> = (written..written + count)
                    .map(|k| (k as i64) ^ (c as i64 * 0x5555))
                    .collect();
                w.write_batch(&v, None, None)?;
            }
            col.close()?;
        }

        rg.close()?;
        written += count;
        rg_i += 1;
    }

    writer.close()?;
    println!("Wrote {total_rows} rows (20 cols, {rg_i} RGs) to {}", out_path.display());
    Ok(())
}
