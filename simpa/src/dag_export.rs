use std::fs::{create_dir_all, OpenOptions};
use std::io::Write;
use std::path::Path;

pub fn append_dag_block_row(
    output_path: &str,
    run_name: &str,
    timestamp: u64,
    miner_id: u64,
    block_id: &str,
    parent_ids: &[String],
    is_blue: bool,
    is_red: bool,
    is_adversarial: bool,
    attack: &str,
    event_type: &str,
    is_released: bool,
) {
    if let Some(parent_dir) = Path::new(output_path).parent() {
        let _ = create_dir_all(parent_dir);
    }

    let file_exists = Path::new(output_path).exists();

    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(output_path)
        .expect("failed to open DAG block export CSV");

    if !file_exists {
        writeln!(
            file,
            "run_name,timestamp,miner_id,block_id,parent_ids,is_blue,is_red,is_adversarial,attack,event_type,is_released"
        )
        .expect("failed to write DAG CSV header");
    }

    let parents_joined = parent_ids.join("|");

    writeln!(
        file,
        "{},{},{},{},\"{}\",{},{},{},{},{},{}",
        run_name,
        timestamp,
        miner_id,
        block_id,
        parents_joined,
        is_blue,
        is_red,
        is_adversarial,
        attack,
        event_type,
        is_released,
    )
    .expect("failed to write DAG block row");
}
