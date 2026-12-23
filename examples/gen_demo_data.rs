use parquet::basic::Compression;
use parquet::column::writer::ColumnWriter;
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::Arc;
use vec_sql::types::{format_date32, format_decimal, parse_date32};

const REGIONS: [&str; 5] = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut out_dir = PathBuf::from("demo_data");
    let mut total_rows: usize = 1_000_000;
    let mut rg_rows: usize = 100_000;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--out" => {
                i += 1;
                if let Some(p) = args.get(i) {
                    out_dir = PathBuf::from(p);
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
            other => {
                eprintln!("Unknown arg: {other}");
                std::process::exit(1);
            }
        }
        i += 1;
    }

    if let Err(e) = fs::create_dir_all(&out_dir) {
        eprintln!("Failed to create '{}': {e}", out_dir.display());
        std::process::exit(1);
    }

    let base_date = match parse_date32("1994-01-01") {
        Ok(d) => d,
        Err(e) => {
            eprintln!("Date init error: {e}");
            std::process::exit(1);
        }
    };

    let csv_path = out_dir.join("demo.csv");
    let pq_path = out_dir.join("demo.parquet");

    if let Err(e) = generate_csv(&csv_path, total_rows, base_date) {
        eprintln!("CSV generation failed: {e}");
        std::process::exit(1);
    }
    if let Err(e) = generate_parquet(&pq_path, total_rows, rg_rows, base_date) {
        eprintln!("Parquet generation failed: {e}");
        std::process::exit(1);
    }

    println!(
        "Generated {total_rows} rows:\n  CSV:     {}\n  Parquet: {}",
        csv_path.display(),
        pq_path.display()
    );
}

fn generate_csv(path: &PathBuf, total_rows: usize, base_date: i32) -> std::io::Result<()> {
    let file = File::create(path)?;
    let mut w = BufWriter::with_capacity(4 * 1024 * 1024, file);
    writeln!(w, "id,price,shipdate,region")?;
    for id in 0..total_rows {
        let price_cents = 1000_i64 + ((id * 37) % 50000) as i64;
        // Spread dates across ~5 years (1994..=1998)
        let date = base_date + ((id % 1825) as i32);
        let region = REGIONS[id % REGIONS.len()];
        writeln!(
            w,
            "{id},{},{},{region}",
            format_decimal(price_cents, 2),
            format_date32(date)
        )?;
    }
    w.flush()
}

fn generate_parquet(
    path: &PathBuf,
    total_rows: usize,
    rg_rows: usize,
    base_date: i32,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema_str = "
        message demo_schema {
            REQUIRED INT64 id;
            REQUIRED FIXED_LEN_BYTE_ARRAY (8) price (DECIMAL(15, 2));
            REQUIRED INT32 shipdate (DATE);
            REQUIRED BYTE_ARRAY region (UTF8);
        }
    ";
    let schema = Arc::new(parse_message_type(schema_str)?);
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let file = File::create(path)?;
    let mut writer = SerializedFileWriter::new(file, schema, props)?;

    let mut written = 0usize;
    while written < total_rows {
        let count = (total_rows - written).min(rg_rows);
        let mut ids = Vec::with_capacity(count);
        let mut prices = Vec::with_capacity(count);
        let mut dates = Vec::with_capacity(count);
        let mut regions = Vec::with_capacity(count);

        for off in 0..count {
            let id = written + off;
            ids.push(id as i64);
            let price_cents = 1000_i64 + ((id * 37) % 50000) as i64;
            prices.push(FixedLenByteArray::from(price_cents.to_be_bytes().to_vec()));
            dates.push(base_date + ((id % 1825) as i32));
            regions.push(ByteArray::from(REGIONS[id % REGIONS.len()]));
        }

        let mut rg = writer.next_row_group()?;
        {
            let mut col = rg.next_column()?.ok_or("missing id col")?;
            if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
                w.write_batch(&ids, None, None)?;
            }
            col.close()?;
        }
        {
            let mut col = rg.next_column()?.ok_or("missing price col")?;
            if let ColumnWriter::FixedLenByteArrayColumnWriter(w) = col.untyped() {
                w.write_batch(&prices, None, None)?;
            }
            col.close()?;
        }
        {
            let mut col = rg.next_column()?.ok_or("missing shipdate col")?;
            if let ColumnWriter::Int32ColumnWriter(w) = col.untyped() {
                w.write_batch(&dates, None, None)?;
            }
            col.close()?;
        }
        {
            let mut col = rg.next_column()?.ok_or("missing region col")?;
            if let ColumnWriter::ByteArrayColumnWriter(w) = col.untyped() {
                w.write_batch(&regions, None, None)?;
            }
            col.close()?;
        }
        rg.close()?;
        written += count;
    }

    writer.close()?;
    Ok(())
}
