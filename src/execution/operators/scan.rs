use crate::error::Result;
use crate::execution::metrics::OperatorMetrics;
use crate::execution::operators::PhysicalOperator;
use crate::sql::catalog::TableSource;
use crate::storage::{CsvBatchReader, ParquetBatchReader, Schema, TableFilter};
use crate::types::DataChunk;
use std::time::Instant;

enum ActiveReader {
    Csv(CsvBatchReader),
    Parquet(ParquetBatchReader),
}

pub struct ScanOperator {
    table_name: String,
    source: TableSource,
    projection: Option<Vec<usize>>,
    filters: Vec<TableFilter>,
    schema: Schema,
    reader: Option<ActiveReader>,
    metrics: OperatorMetrics,
}

impl ScanOperator {
    pub fn new(
        table_name: String,
        source: TableSource,
        projection: Option<Vec<usize>>,
        filters: Vec<TableFilter>,
    ) -> Result<Self> {
        let schema = match &projection {
            Some(indices) => source.schema().project(indices)?,
            None => source.schema().clone(),
        };
        Ok(Self {
            table_name,
            source,
            projection,
            filters,
            schema,
            reader: None,
            metrics: OperatorMetrics::default(),
        })
    }
}

impl PhysicalOperator for ScanOperator {
    fn name(&self) -> &str {
        match self.source {
            TableSource::Csv(_) => "CsvScan",
            TableSource::Parquet(_) => "ParquetScan",
        }
    }

    fn detail(&self) -> String {
        let cols: Vec<&str> = self.schema.columns.iter().map(|c| c.name.as_str()).collect();
        let mut s = format!("{}, cols=[{}]", self.table_name, cols.join(", "));
        if !self.filters.is_empty() {
            let f: Vec<String> = self
                .filters
                .iter()
                .map(|tf| {
                    let col_name = self
                        .source
                        .schema()
                        .columns
                        .get(tf.col_idx)
                        .map(|c| c.name.as_str())
                        .unwrap_or("?");
                    format!("{col_name} {} {}", tf.op.symbol(), tf.value.format_display())
                })
                .collect();
            s.push_str(&format!(", pushdown=[{}]", f.join(", ")));
        }
        s
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn open(&mut self) -> Result<()> {
        let t0 = Instant::now();
        self.metrics = OperatorMetrics::default();
        self.reader = Some(match &self.source {
            TableSource::Csv(csv) => ActiveReader::Csv(csv.scan(self.projection.clone())?),
            TableSource::Parquet(pq) => {
                let r = pq.scan(self.projection.clone(), self.filters.clone())?;
                self.metrics.row_groups_total = r.row_groups_total;
                ActiveReader::Parquet(r)
            }
        });
        self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        Ok(())
    }

    fn next_chunk(&mut self) -> Result<Option<DataChunk>> {
        let t0 = Instant::now();
        let Some(reader) = self.reader.as_mut() else {
            return Ok(None);
        };
        let chunk = match reader {
            ActiveReader::Csv(r) => r.next_chunk()?,
            ActiveReader::Parquet(r) => {
                let c = r.next_chunk()?;
                self.metrics.row_groups_total = r.row_groups_total;
                self.metrics.row_groups_pruned = r.row_groups_pruned;
                c
            }
        };
        self.metrics.elapsed_ns += t0.elapsed().as_nanos() as u64;
        if let Some(ref c) = chunk {
            self.metrics.rows_out += c.len() as u64;
            self.metrics.batches_out += 1;
        }
        Ok(chunk)
    }

    fn metrics(&self) -> OperatorMetrics {
        self.metrics.clone()
    }

    fn children(&self) -> Vec<&dyn PhysicalOperator> {
        Vec::new()
    }
}
