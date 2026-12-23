use std::fs::File;
use std::io::Write;
use tempfile::TempDir;
use vec_sql::cli::format_csv;
use vec_sql::storage::parse_schema_spec;
use vec_sql::{Engine, ExecutionEngine, QueryResult};

fn setup_engine(dir: &TempDir) -> Engine {
    let sales_path = dir.path().join("sales.csv");
    {
        let mut f = File::create(&sales_path).unwrap();
        writeln!(f, "id,grp,qty,price,dt,name").unwrap();
        writeln!(f, "1,A,10,12.345,1996-02-29,Alice").unwrap();
        writeln!(f, "2,A,10,1.500,1996-03-01,Bob").unwrap();
        writeln!(f, "3,A,20,,1997-02-28,中文测试").unwrap();
        writeln!(f, "4,B,5,99.995,1998-12-31,Charlie").unwrap();
        writeln!(f, "5,B,,0.005,1998-12-31,alice").unwrap();
        writeln!(f, "6,B,5,10.000,1999-01-15,DAVE").unwrap();
        writeln!(f, "7,C,3,2.344,2000-02-29,").unwrap();
    }
    let dim_path = dir.path().join("dim.csv");
    {
        let mut f = File::create(&dim_path).unwrap();
        writeln!(f, "grp,label,mult").unwrap();
        writeln!(f, "A,Alpha,2").unwrap();
        writeln!(f, "B,Beta,3").unwrap();
        writeln!(f, "C,Gamma,1").unwrap();
    }
    let mut engine = Engine::new();
    let sales_schema =
        parse_schema_spec("id:int64,grp:varchar,qty:int64,price:decimal(10,3),dt:date,name:varchar")
            .unwrap();
    let dim_schema = parse_schema_spec("grp:varchar,label:varchar,mult:int64").unwrap();
    engine
        .catalog_mut()
        .register_csv_with_schema("sales", &sales_path, sales_schema)
        .unwrap();
    engine
        .catalog_mut()
        .register_csv_with_schema("dim", &dim_path, dim_schema)
        .unwrap();
    engine
}

fn run_csv(engine: &mut Engine, sql: &str) -> String {
    match engine.execute_sql(sql).unwrap() {
        QueryResult::Rows { schema, chunks, .. } => format_csv(&schema, &chunks),
        QueryResult::Explain(s) => s,
    }
}

fn assert_vec_eq_row(engine: &mut Engine, sql: &str) -> String {
    engine.set_engine(ExecutionEngine::Vectorized);
    engine.set_threads(1);
    let vec_out = run_csv(engine, sql);

    engine.set_engine(ExecutionEngine::Row);
    engine.set_threads(1);
    let row_out = run_csv(engine, sql);

    assert_eq!(vec_out, row_out, "mismatch for SQL: {sql}");
    vec_out
}

#[test]
fn test_with_cte_single_chained_and_join() {
    let dir = TempDir::new().unwrap();
    let mut engine = setup_engine(&dir);

    let sql = "\
        WITH base AS (SELECT id, grp, qty FROM sales WHERE qty IS NOT NULL), \
             agg AS (SELECT grp, SUM(qty) AS total_qty FROM base GROUP BY grp) \
        SELECT a.grp, d.label, a.total_qty * d.mult AS weighted \
        FROM agg a JOIN dim d ON a.grp = d.grp \
        ORDER BY a.grp";
    let out = assert_vec_eq_row(&mut engine, sql);
    assert_eq!(
        out,
        "grp,label,weighted\n\
         A,Alpha,80\n\
         B,Beta,30\n\
         C,Gamma,3\n"
    );

    let exp = run_csv(&mut engine, &format!("EXPLAIN LOGICAL {sql}"));
    assert!(exp.contains("EXPLAIN LOGICAL"));
    assert!(exp.contains("Join"));
}

#[test]
fn test_scalar_functions_coalesce_round_substring_case_extract() {
    let dir = TempDir::new().unwrap();
    let mut engine = setup_engine(&dir);

    let sql = "\
        SELECT \
            id, \
            COALESCE(qty, -1) AS q, \
            ROUND(price, 2) AS rp, \
            SUBSTRING(COALESCE(name, 'N/A'), 1, 2) AS sub2, \
            SUBSTR(COALESCE(name, 'N/A'), 2) AS sub_rest, \
            LOWER(COALESCE(name, 'N/A')) AS lo, \
            UPPER(COALESCE(name, 'N/A')) AS hi, \
            EXTRACT(YEAR FROM dt) AS yr, \
            EXTRACT(MONTH FROM dt) AS mo, \
            EXTRACT(DAY FROM dt) AS dy \
        FROM sales \
        ORDER BY id";
    let out = assert_vec_eq_row(&mut engine, sql);
    assert_eq!(
        out,
        "id,q,rp,sub2,sub_rest,lo,hi,yr,mo,dy\n\
         1,10,12.350,Al,lice,alice,ALICE,1996,2,29\n\
         2,10,1.500,Bo,ob,bob,BOB,1996,3,1\n\
         3,20,,中文,文测试,中文测试,中文测试,1997,2,28\n\
         4,5,100.000,Ch,harlie,charlie,CHARLIE,1998,12,31\n\
         5,-1,0.010,al,lice,alice,ALICE,1998,12,31\n\
         6,5,10.000,DA,AVE,dave,DAVE,1999,1,15\n\
         7,3,2.340,N/,/A,n/a,N/A,2000,2,29\n"
    );

    // Float & negative digits ROUND, plus EXTRACT in WHERE and GROUP BY
    let sql2 = "\
        SELECT EXTRACT(YEAR FROM dt) AS yr, ROUND(CAST(SUM(COALESCE(qty, 0)) AS DOUBLE), -1) AS r10 \
        FROM sales \
        WHERE SUBSTRING(LOWER(COALESCE(name, '')), 1, 1) <> 'z' \
        GROUP BY EXTRACT(YEAR FROM dt) \
        ORDER BY yr";
    let out2 = assert_vec_eq_row(&mut engine, sql2);
    assert_eq!(
        out2,
        "yr,r10\n\
         1996,20\n\
         1997,20\n\
         1998,10\n\
         1999,10\n\
         2000,0\n"
    );

    // SUBSTRING start <= 0 SQL standard clamping
    let sql3 = "SELECT SUBSTRING(name, 0, 3) AS s0 FROM sales WHERE id = 1";
    let out3 = assert_vec_eq_row(&mut engine, sql3);
    assert_eq!(out3, "s0\nAl\n");
}

#[test]
fn test_count_distinct_global_grouped_and_nulls() {
    let dir = TempDir::new().unwrap();
    let mut engine = setup_engine(&dir);

    let g_sql = "SELECT COUNT(DISTINCT qty) AS dq, COUNT(DISTINCT LOWER(name)) AS dn FROM sales";
    let g_out = assert_vec_eq_row(&mut engine, g_sql);
    // qty distinct non-null: {10, 20, 5, 3} -> 4
    // LOWER(name) distinct non-null: {alice, bob, 中文测试, charlie, dave} -> 5
    assert_eq!(g_out, "dq,dn\n4,5\n");

    let grp_sql = "SELECT grp, COUNT(DISTINCT qty) AS dq, COUNT(qty) AS cq, COUNT(*) AS cstar FROM sales GROUP BY grp ORDER BY grp";
    let grp_out = assert_vec_eq_row(&mut engine, grp_sql);
    assert_eq!(
        grp_out,
        "grp,dq,cq,cstar\n\
         A,2,3,3\n\
         B,1,2,3\n\
         C,1,1,1\n"
    );
}

#[test]
fn test_window_functions_and_post_agg_window() {
    let dir = TempDir::new().unwrap();
    let mut engine = setup_engine(&dir);

    let sql = "\
        SELECT \
            id, grp, qty, \
            ROW_NUMBER() OVER (PARTITION BY grp ORDER BY qty DESC, id ASC) AS rn, \
            RANK() OVER (PARTITION BY grp ORDER BY qty DESC) AS rk, \
            DENSE_RANK() OVER (PARTITION BY grp ORDER BY qty DESC) AS drk, \
            SUM(qty) OVER (PARTITION BY grp ORDER BY qty DESC) AS rsum, \
            SUM(qty) OVER (PARTITION BY grp) AS psum, \
            COUNT(*) OVER (PARTITION BY grp) AS pcnt, \
            COUNT(qty) OVER (PARTITION BY grp) AS pnonnull \
        FROM sales \
        ORDER BY grp, rn";
    let out = assert_vec_eq_row(&mut engine, sql);
    assert_eq!(
        out,
        "id,grp,qty,rn,rk,drk,rsum,psum,pcnt,pnonnull\n\
         3,A,20,1,1,1,20,40,3,3\n\
         1,A,10,2,2,2,40,40,3,3\n\
         2,A,10,3,2,2,40,40,3,3\n\
         4,B,5,1,1,1,10,10,3,2\n\
         6,B,5,2,1,1,10,10,3,2\n\
         5,B,,3,3,2,10,10,3,2\n\
         7,C,3,1,1,1,3,3,1,1\n"
    );

    // Post-aggregate window function
    let sql_agg_win = "\
        SELECT grp, SUM(qty) AS total, RANK() OVER (ORDER BY SUM(qty) DESC) AS r \
        FROM sales \
        GROUP BY grp \
        ORDER BY r, grp";
    let out2 = assert_vec_eq_row(&mut engine, sql_agg_win);
    assert_eq!(
        out2,
        "grp,total,r\n\
         A,40,1\n\
         B,10,2\n\
         C,3,3\n"
    );
}
