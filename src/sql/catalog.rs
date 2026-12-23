use crate::error::{EngineError, Result};
use crate::storage::{CsvOptions, CsvTableSource, ParquetTableSource, Schema, default_table_name};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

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
            "tsv" => Ok(TableSource::Csv(CsvTableSource::open_with_options(
                path,
                CsvOptions {
                    delimiter: b'\t',
                    has_header: true,
                },
            )?)),
            _ => Err(EngineError::StorageError(format!(
                "unsupported file format '{}' (expected .csv, .tsv, or .parquet)",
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

#[derive(Debug, Clone)]
pub struct Catalog {
    tables: BTreeMap<String, TableSource>,
    external_access: bool,
    allowed_dir: Option<PathBuf>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            tables: BTreeMap::new(),
            external_access: true,
            allowed_dir: None,
        }
    }
}

impl Catalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn external_access(&self) -> bool {
        self.external_access
    }

    pub fn set_external_access(&mut self, enabled: bool) {
        self.external_access = enabled;
    }

    pub fn allowed_dir(&self) -> Option<&Path> {
        self.allowed_dir.as_deref()
    }

    pub fn set_allowed_dir(&mut self, dir: Option<PathBuf>) -> Result<()> {
        self.allowed_dir = match dir {
            Some(p) => Some(p.canonicalize().map_err(|e| {
                EngineError::StorageError(format!("invalid allowed_dir '{}': {e}", p.display()))
            })?),
            None => None,
        };
        Ok(())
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
            if matches!(ext.as_str(), "parquet" | "pq" | "csv" | "tsv") {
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
            if !self.external_access {
                return Err(EngineError::BindError(
                    "external file access is disabled".to_string(),
                ));
            }
            let target = Path::new(name_or_path);
            if let Some(ref root) = self.allowed_dir {
                let canon = target.canonicalize().map_err(|e| {
                    EngineError::StorageError(format!("cannot open file '{name_or_path}': {e}"))
                })?;
                if !canon.starts_with(root) {
                    return Err(EngineError::BindError(format!(
                        "file path '{name_or_path}' is outside allowed directory"
                    )));
                }
                return TableSource::open_file(&canon);
            }
            return TableSource::open_file(target);
        }
        self.get_table(name_or_path)
            .cloned()
            .ok_or_else(|| EngineError::BindError(format!("unknown table '{name_or_path}'")))
    }

    pub fn list_tables(&self) -> Vec<(&str, &TableSource)> {
        self.tables.iter().map(|(k, v)| (k.as_str(), v)).collect()
    }
}
