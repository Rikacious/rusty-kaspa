use std::fs::{OpenOptions, create_dir_all};
use std::io::Write;
use std::path::Path;

pub fn append_mined_block_row(
    output_path: &str,
    run_name: &str,
    timestamp: u64,
    miner_id: u64,
    block_id: &str,
    parent_ids: &[String],
    is_adversarial: bool,
    attack: &str,
    event_type: &str,
    is_released: bool,
) {
    if let Some(parent_dir) = Path::new(output_path).parent() {
        let _ = create_dir_all(parent_dir);
    }

    let file_exists = Path::new(output_path).exists();

    let mut file = OpenOptions::new().create(true).append(true).open(output_path).expect("failed to open mined-block DAG export CSV");

    if !file_exists {
        writeln!(file, "run_name,timestamp,miner_id,block_id,parent_ids,is_adversarial,attack,event_type,is_released")
            .expect("failed to write mined-block DAG CSV header");
    }

    let parents_joined = parent_ids.join("|");

    writeln!(
        file,
        "{},{},{},{},\"{}\",{},{},{},{}",
        run_name, timestamp, miner_id, block_id, parents_joined, is_adversarial, attack, event_type, is_released
    )
    .expect("failed to write mined-block DAG row");
}
