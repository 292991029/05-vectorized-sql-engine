use crate::error::{EngineError, Result};
use crate::storage::{CsvTableSource, ParquetTableSource, Schema, default_table_name};
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Debug, Clone)]
pub enum TableSource {
    Csv(CsvTableSource),
    Parquet(ParquetTableSource),
}

impl TableSource {
    pub fn open_file(path: &Path) -> Result<Self> {
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_default();
        match ext.as_str() {
            "parquet" | "pq" => Ok(TableSource::Parquet(ParquetTableSource::open(path)?)),
            "csv" | "tbl" => Ok(TableSource::Csv(CsvTableSource::open(path)?)),
            _ => Err(EngineError::StorageError(format!(
                "unsupported file format '{}' (expected .csv or .parquet)",
                path.display()
            ))),
        }
    }

    pub fn schema(&self) -> &Schema {
        match self {
            TableSource::Csv(s) => &s.schema,
            TableSource::Parquet(s) => &s.schema,
        }
    }

    pub fn format_name(&self) -> &'static str {
        match self {
            TableSource::Csv(_) => "CSV",
            TableSource::Parquet(_) => "PARQUET",
        }
    }

    pub fn path(&self) -> &Path {
        match self {
            TableSource::Csv(s) => &s.path,
            TableSource::Parquet(s) => &s.path,
        }
    }

    pub fn estimated_rows(&self) -> Option<u64> {
        match self {
            TableSource::Csv(s) => s.estimated_rows,
            TableSource::Parquet(s) => Some(s.num_rows),
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct Catalog {
    tables: BTreeMap<String, TableSource>,
}

impl Catalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_file(&mut self, name: impl Into<String>, path: &Path) -> Result<()> {
        let name = name.into();
        let source = TableSource::open_file(path)?;
        self.tables.insert(name.to_ascii_lowercase(), source);
        Ok(())
    }

    pub fn register_csv_with_schema(
        &mut self,
        name: impl Into<String>,
        path: &Path,
        schema: Schema,
    ) -> Result<()> {
        let name = name.into();
        let source = TableSource::Csv(CsvTableSource::open_with_schema(path, schema, true)?);
        self.tables.insert(name.to_ascii_lowercase(), source);
        Ok(())
    }

    pub fn register_dir(&mut self, dir: &Path) -> Result<usize> {
        let mut count = 0usize;
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let ext = path
                .extension()
                .and_then(|e| e.to_str())
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_default();
            if matches!(ext.as_str(), "parquet" | "pq" | "csv") {
                let name = default_table_name(&path);
                self.register_file(name, &path)?;
                count += 1;
            }
        }
        Ok(count)
    }

    pub fn get_table(&self, name: &str) -> Option<&TableSource> {
        self.tables.get(&name.to_ascii_lowercase())
    }

    pub fn resolve_table_or_file(&self, name_or_path: &str, is_file_path: bool) -> Result<TableSource> {
        if is_file_path {
            return TableSource::open_file(Path::new(name_or_path));
        }
        self.get_table(name_or_path)
            .cloned()
            .ok_or_else(|| EngineError::BindError(format!("unknown table '{name_or_path}'")))
    }

    pub fn list_tables(&self) -> Vec<(&str, &TableSource)> {
        self.tables.iter().map(|(k, v)| (k.as_str(), v)).collect()
    }
}
