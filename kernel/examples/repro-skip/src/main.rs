//! Repro for the boolean-column stats-skipping regression tracked against commit
//! e34df52ce6731622d2d4c33302d0d348b3efd882 ("fix: drop predicate refs to non-stats columns
//! during rewrite", #2575). See ../gen_bool_table.py for the table this expects as input.
use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::{DeltaResult, Expression, Predicate, Snapshot};
use delta_kernel_default_engine::storage::store_from_url_opts;
use delta_kernel_default_engine::DefaultEngineBuilder;

fn try_main() -> DeltaResult<()> {
    let path = std::env::args().nth(1).expect("usage: repro-skip <table-path>");
    let url = delta_kernel::try_parse_uri(&path)?;
    let store = store_from_url_opts(&url, HashMap::<&str, String>::new())?;
    let engine = DefaultEngineBuilder::new(store).build();

    let snapshot = Snapshot::builder_for(url).build(&engine)?;

    let predicate = Predicate::eq(Expression::column(["value1"]), Expression::literal(false));
    let scan = snapshot
        .scan_builder()
        .with_predicate(Some(Arc::new(predicate)))
        .build()?;

    println!("physical_predicate: {:?}", scan.physical_predicate());

    let mut paths: Vec<String> = vec![];
    for md in scan.scan_metadata(&engine)? {
        let md = md?;
        paths = md.visit_scan_files(paths, |ps: &mut Vec<String>, scan_file| {
            ps.push(scan_file.path)
        })?;
    }

    println!("Files visited for predicate `value1 = false`:");
    for p in &paths {
        println!("  {p}");
    }
    println!("Total files visited: {}", paths.len());
    println!(
        "Expected: 1 (part=true's stats are min=true/max=true, unsatisfiable for value1 = false)"
    );

    Ok(())
}

fn main() -> std::process::ExitCode {
    match try_main() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            println!("{e:#?}");
            std::process::ExitCode::FAILURE
        }
    }
}
