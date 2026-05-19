use crate::simulator::miner::AttackStrategy; //added
use async_channel::unbounded; //commented before
use simulator::adversarial_metrics::{SharedAdversarialMetrics, new_shared_metrics};
use std::collections::BTreeSet;
use std::collections::HashMap; //added //added

use clap::Parser;
use futures::{Future, future::try_join_all};
use itertools::Itertools;
use kaspa_alloc::init_allocator_with_default_settings;
use kaspa_consensus::{
    config::ConfigBuilder,
    consensus::Consensus,
    constants::perf::PerfParams,
    model::stores::{
        block_transactions::BlockTransactionsStoreReader,
        ghostdag::{GhostdagStoreReader, KType},
        headers::HeaderStoreReader,
        relations::RelationsStoreReader,
    },
    params::{DEVNET_PARAMS, ForkActivation, NETWORK_DELAY_BOUND, OverrideParams, Params, SIMNET_PARAMS, TenBps},
};
use kaspa_consensus_core::{
    BlockHashSet, BlockLevel, HashMapCustomHasher, api::ConsensusApi, block::Block, blockstatus::BlockStatus,
    config::bps::calculate_ghostdag_k, errors::block::BlockProcessResult, mining_rules::MiningRules, tx::TransactionType,
};
use kaspa_consensus_notify::root::ConsensusNotificationRoot;
use kaspa_core::{
    info,
    task::{service::AsyncService, tick::TickService},
    time::unix_now,
    trace, warn,
};
use kaspa_database::prelude::ConnBuilder;
use kaspa_database::{create_temp_db, load_existing_db};
use kaspa_hashes::Hash;
use kaspa_perf_monitor::{builder::Builder, counters::CountersSnapshot};
use kaspa_utils::fd_budget;
use simulator::network::KaspaNetworkSimulator;
use std::{collections::VecDeque, sync::Arc, time::Duration};

mod blocks_json;
mod dag_visualizer_classifier;
pub mod simulator;

/// Kaspa Network Simulator
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Simulation blocks per second
    #[arg(short, long, default_value_t = 1.0)]
    bps: f64,

    /// Simulation delay (seconds)
    #[arg(short, long, default_value_t = 2.0)]
    delay: f64,

    /// Number of miners
    #[arg(short, long, default_value_t = 1)]
    miners: u64,

    /// Target transactions per block
    #[arg(short, long, default_value_t = 200)]
    tpb: u64,

    /// Target simulation time (seconds)
    #[arg(short, long, default_value_t = 600)]
    sim_time: u64,

    /// Target number of blocks the simulation should produce (overrides --sim-time if specified)
    #[arg(short = 'n', long)]
    target_blocks: Option<u64>,

    /// Number of pool-thread threads used by the header and body processors.
    /// Defaults to the number of logical CPU cores.
    #[arg(short, long)]
    processors_threads: Option<usize>,

    /// Number of pool-thread threads used by the virtual processor (for parallel transaction verification).
    /// Defaults to the number of logical CPU cores.
    #[arg(short, long)]
    virtual_threads: Option<usize>,

    /// If on, validates headers first before starting to validate block bodies
    #[arg(short = 'f', long, default_value_t = false)]
    headers_first: bool,

    /// Applies a scale factor to memory allocation bounds
    #[arg(long, default_value_t = 1.0)]
    ram_scale: f64,

    /// Logging level for all subsystems {off, error, warn, info, debug, trace}
    ///  -- You may also specify `<subsystem>=<level>,<subsystem2>=<level>,...` to set the log level for individual subsystems
    #[arg(long = "loglevel", default_value = format!("info,{}=trace", env!("CARGO_PKG_NAME")))]
    log_level: String,

    /// Output directory to save the simulation DB
    #[arg(short, long)]
    output_dir: Option<String>,

    /// Input directory of a previous simulation DB (NOTE: simulation args must be compatible with the original run)
    #[arg(short, long)]
    input_dir: Option<String>,

    /// Indicates whether to test pruning. Currently this means we shorten the pruning constants and avoid validating
    /// the DAG in a separate consensus following the simulation phase
    #[arg(long, default_value_t = false)]
    test_pruning: bool,

    /// Use the legacy full-window DAA mechanism (note: the size of this window scales with bps)
    #[arg(long, default_value_t = false)]
    daa_legacy: bool,

    /// Use testnet-11 consensus params
    #[arg(long, default_value_t = false)]
    testnet11: bool,

    /// Use simnet consensus params with K=5  
    #[arg(long, default_value_t = false)]
    simnet: bool,
    /// Enable performance metrics: cpu, memory, disk io usage
    #[arg(long, default_value_t = false)]
    perf_metrics: bool,
    #[arg(long, default_value_t = 10)]
    perf_metrics_interval_sec: u64,

    /// Enable rocksdb statistics
    #[arg(long, default_value_t = false)]
    rocksdb_stats: bool,
    #[arg(long)]
    rocksdb_stats_period_sec: Option<u32>,
    #[arg(long)]
    rocksdb_files_limit: Option<i32>,
    #[arg(long)]
    rocksdb_mem_budget: Option<usize>,
    #[arg(long, default_value_t = false)]
    long_payload: bool,
    #[arg(long)]
    retention_period_days: Option<f64>,

    #[arg(long)]
    override_params_output: Option<String>,

    #[arg(long)]
    blocks_json_gz_output_path: Option<String>,

    /// Analyze convergence metrics from loaded database  
    #[arg(long, default_value_t = false)]
    analyze_convergence: bool,
    /// Analyze quantitative blue/red dynamics from loaded database    
    #[arg(long, default_value_t = false)]
    analyze_dynamics: bool,
    /// Analyze convergence metrics from loaded database    
    ///#[arg(long, default_value_t = false)]    
    ///analyze_convergence: bool,
    /// Adversarial hash power fraction (0.0-1.0)  
    #[arg(long, default_value_t = 0.0)]
    adversarial_hash_power: f64,

    /// Attack strategy: none, withhold, or burst  
    #[arg(long, default_value = "none")]
    attack_strategy: String,

    /// Number of blocks to accumulate before burst release  
    #[arg(long, default_value_t = 5)]
    burst_size: u64,
    /// Track formal adversarial advantage samples
    #[arg(long, default_value_t = false)]
    track_advantage: bool,

    /// Export adversarial metrics to a CSV file
    #[arg(long)]
    adversarial_metrics_output: Option<String>,
    /// Print attack event summary
    #[arg(long, default_value_t = false)]
    summarize_attack_events: bool,

    /// Output CSV file for attack events
    #[arg(long)]
    attack_events_output: Option<String>,
    /// Output CSV file for final accepted DAG topology
    #[arg(long)]
    dag_topology_output: Option<String>,

    /// Include genesis block in DAG topology export
    #[arg(long, default_value_t = false)]
    dag_topology_include_genesis: bool,
    /// Run freeloading bound analysis on adversarial release events
    #[arg(long, default_value_t = false)]
    test_freeloading_bound: bool,

    /// Bound factor for freeloading analysis, default is 4.0 * k
    #[arg(long, default_value_t = 4.0)]
    freeloader_bound_factor: f64,
    /// Run empirical safety/liveness analysis on the final DAG
    #[arg(long, default_value_t = false)]
    test_safety_liveness: bool,

    /// Confirmation depth in blue-score units for safety/liveness analysis
    #[arg(long, default_value_t = 20)]
    confirmation_depth: u64,
    /// Run hourglass-style ordering recovery analysis
    #[arg(long, default_value_t = false)]
    test_hourglass: bool,

    /// Maximum anticone size for an hourglass candidate
    #[arg(long, default_value_t = 1)]
    hourglass_anticone_threshold: usize,

    /// Minimum confirmation margin for an hourglass candidate
    #[arg(long, default_value_t = 10)]
    hourglass_confirmation_margin: u64,

    /// Maximum blue-score distance for matching a disruptive adversarial release
    #[arg(long, default_value_t = 5)]
    hourglass_disruption_window: u64,
}

fn parse_attack_strategy(strategy: &str, adversarial_hash_power: f64, burst_size: u64) -> AttackStrategy {
    match strategy {
        "withhold" => AttackStrategy::Withhold(adversarial_hash_power),
        "burst" => AttackStrategy::BurstRelease(burst_size),
        "none" => AttackStrategy::None,
        other => panic!("Unknown attack strategy: {}", other),
    }
}

#[cfg(feature = "heap")]
#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

fn main() {
    #[cfg(feature = "heap")]
    let _profiler = dhat::Profiler::builder().file_name("simpa-heap.json").build();

    init_allocator_with_default_settings();

    // Get CLI arguments
    let args = Args::parse();

    // Initialize the logger
    cfg_if::cfg_if! {
        if #[cfg(feature = "semaphore-trace")] {
            kaspa_core::log::init_logger(None, &format!("{},{}=debug", args.log_level, kaspa_utils::sync::semaphore_module_path()));
        } else {
            kaspa_core::log::init_logger(None, &args.log_level);
        }
    };

    // Configure the panic behavior
    // As we log the panic, we want to set it up after the logger
    kaspa_core::panic::configure_panic();

    // Print package name and version
    info!("{} v{}", env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"));

    main_impl(args);
}

fn main_impl(mut args: Args) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let adversarial_metrics = new_shared_metrics();

    let stop_perf_monitor = args.perf_metrics.then(|| {
        let ts = Arc::new(TickService::new());

        let cb = move |counters: CountersSnapshot| {
            trace!("[{}] {}", kaspa_perf_monitor::SERVICE_NAME, counters.to_process_metrics_display());
            trace!("[{}] {}", kaspa_perf_monitor::SERVICE_NAME, counters.to_io_metrics_display());
            #[cfg(feature = "heap")]
            trace!("heap stats: {:?}", dhat::HeapStats::get());
        };
        let m = Arc::new(
            Builder::new()
                .with_fetch_interval(Duration::from_secs(args.perf_metrics_interval_sec))
                .with_fetch_cb(cb)
                .with_tick_service(ts.clone())
                .build(),
        );
        let monitor = m.clone();
        rt.spawn(async move { monitor.start().await });
        m.stop()
    });

    if args.miners > 1 {
        warn!(
            "Warning: number of miners was configured to {}. Currently each miner added doubles the simulation
        memory and runtime footprint, while a single miner is sufficient for most simulation purposes (delay is simulated anyway).",
            args.miners
        );
    }
    args.bps = if args.testnet11 { TenBps::bps() as f64 } else { args.bps };
    let mut params = if args.testnet11 { SIMNET_PARAMS } else { DEVNET_PARAMS };
    params.crescendo_activation = ForkActivation::always();
    params.coinbase_maturity = 200;
    params.storage_mass_parameter = 10_000;
    let mut builder = ConfigBuilder::new(params)
        .apply_args(|config| apply_args_to_consensus_params(&args, &mut config.params))
        .apply_args(|config| apply_args_to_perf_params(&args, &mut config.perf))
        .adjust_perf_params_to_consensus_params()
        .apply_args(|config| {
            config.ram_scale = args.ram_scale;
            config.retention_period_days = args.retention_period_days;
        })
        .skip_proof_of_work()
        .enable_sanity_checks();
    if !args.test_pruning {
        builder = builder.set_archival();
    }
    let config = Arc::new(builder.build());
    let default_fd = fd_budget::limit() / 2;
    let mut conn_builder = ConnBuilder::default().with_parallelism(num_cpus::get()).with_files_limit(default_fd);
    if let Some(rocksdb_files_limit) = args.rocksdb_files_limit {
        conn_builder = conn_builder.with_files_limit(rocksdb_files_limit);
    }
    if let Some(rocksdb_mem_budget) = args.rocksdb_mem_budget {
        conn_builder = conn_builder.with_mem_budget(rocksdb_mem_budget);
    }

    if let Some(output_path) = args.override_params_output {
        let override_params: OverrideParams = config.params.clone().into();
        let override_params_json = serde_json::to_string_pretty(&override_params).unwrap();
        std::fs::write(output_path, override_params_json).expect("Unable to write override_params to file");
    }

    // Load an existing consensus or run the simulation
    let (consensus, _lifetime) = if let Some(input_dir) = args.input_dir {
        let mut config = (*config).clone();
        config.process_genesis = false;
        let config = Arc::new(config);
        let (lifetime, db) = match (args.rocksdb_stats, args.rocksdb_stats_period_sec) {
            (true, Some(rocksdb_stats_period_sec)) => {
                load_existing_db!(input_dir, conn_builder.enable_stats().with_stats_period(rocksdb_stats_period_sec))
            }
            (true, None) => load_existing_db!(input_dir, conn_builder.enable_stats()),
            (false, _) => load_existing_db!(input_dir, conn_builder),
        };
        let (dummy_notification_sender, _) = unbounded();
        let notification_root = Arc::new(ConsensusNotificationRoot::new(dummy_notification_sender));
        let consensus = Arc::new(Consensus::new(
            db,
            config.clone(),
            Default::default(),
            notification_root,
            Default::default(),
            Default::default(),
            unix_now(),
            Arc::new(MiningRules::default()),
        ));
        (consensus, lifetime)
    } else {
        let until = if args.target_blocks.is_none() { config.genesis.timestamp + args.sim_time * 1000 } else { u64::MAX }; // milliseconds
        let mut sim = KaspaNetworkSimulator::new(args.delay, args.bps, args.target_blocks, config.clone(), args.output_dir);
        //
        // Parse adversarial parameters
        assert!((0.0..=1.0).contains(&args.adversarial_hash_power), "adversarial_hash_power must be between 0.0 and 1.0");
        assert!(args.burst_size > 0, "burst_size must be > 0");

        let attack_strategy = parse_attack_strategy(&args.attack_strategy, args.adversarial_hash_power, args.burst_size);

        // modified
        let (consensus, handles, lifetime) = if args.adversarial_hash_power > 0.0 {
            println!("Using adversarial initialization");
            sim.init_with_adversarial(
                args.miners,
                args.tpb,
                args.rocksdb_stats,
                args.rocksdb_stats_period_sec,
                args.rocksdb_files_limit,
                args.rocksdb_mem_budget,
                args.long_payload,
                args.adversarial_hash_power,
                attack_strategy,
                adversarial_metrics.clone(),
            )
            .run(until)
        } else {
            sim.init(
                args.miners,
                args.tpb,
                args.rocksdb_stats,
                args.rocksdb_stats_period_sec,
                args.rocksdb_files_limit,
                args.rocksdb_mem_budget,
                args.long_payload,
                adversarial_metrics.clone(),
            )
            .run(until)
        };

        println!(
            "Adversarial config: hash_power={}, strategy={}, burst_size={}",
            args.adversarial_hash_power, args.attack_strategy, args.burst_size
        );
        consensus.shutdown(handles);
        (consensus, lifetime)
    };
    //modification for convergence calling analysis function
    if args.analyze_convergence {
        let _results = analyze_convergence_metrics(&consensus, config.params.genesis.hash);
        //info!("[Convergence Analysis]");
        //info!("Average stabilization time: {:.2} blocks", results.avg_stabilization_time);
        //info!("Blue score variance: {:.2}", results.blue_score_variance);
        //info!("Red block ratio: {:.2}%", results.red_block_ratio);
        //info!("Competing tips observed: {}", results.competing_tips);
        //info!("Total blocks analyzed: {}", results.total_blocks);
    }
    // modification for quantitative dynamics

    if args.analyze_dynamics {
        let _results = analyze_quantitative_dynamics(&consensus, config.params.genesis.hash);
        // Results are already logged inside the function
    }
    if args.track_advantage {
        log_advantage_summary(&adversarial_metrics);
    }

    if args.summarize_attack_events {
        log_attack_event_summary(&adversarial_metrics);
    }

    if let Some(output_path) = &args.adversarial_metrics_output {
        export_adversarial_metrics_csv(&adversarial_metrics, output_path);
    }

    if let Some(output_path) = &args.attack_events_output {
        export_attack_events_csv(&adversarial_metrics, output_path);
    }
    if let Some(output_path) = &args.dag_topology_output {
        export_dag_topology_csv(&consensus, config.params.genesis.hash, output_path, args.dag_topology_include_genesis);

        let dag_json_output_path = if output_path.ends_with("_dag_topology.csv") {
            output_path.replace("_dag_topology.csv", "_dag_frames.json")
        } else if output_path.ends_with(".csv") {
            output_path.replace(".csv", "_dag_frames.json")
        } else {
            format!("{}_dag_frames.json", output_path)
        };

        export_dag_visualization_json(
            &consensus,
            config.params.genesis.hash,
            &dag_json_output_path,
            args.dag_topology_include_genesis,
        );

        let tx_order_snapshots_output_path = if output_path.ends_with("_dag_topology.csv") {
            output_path.replace("_dag_topology.csv", "_tx_order_snapshots.csv")
        } else if output_path.ends_with(".csv") {
            output_path.replace(".csv", "_tx_order_snapshots.csv")
        } else {
            format!("{}_tx_order_snapshots.csv", output_path)
        };

        export_tx_order_snapshots_csv(
            &consensus,
            config.params.genesis.hash,
            &tx_order_snapshots_output_path,
            args.dag_topology_include_genesis,
        );
    }
    if args.test_freeloading_bound {
        log_freeloading_bound_summary(&consensus, &adversarial_metrics, config.ghostdag_k(), args.freeloader_bound_factor);
    }
    if args.test_safety_liveness {
        log_safety_liveness_summary(&consensus, config.params.genesis.hash, args.confirmation_depth);
    }
    if args.test_hourglass {
        log_hourglass_recovery_summary(
            &consensus,
            config.params.genesis.hash,
            &adversarial_metrics,
            args.hourglass_anticone_threshold,
            args.hourglass_confirmation_margin,
            args.hourglass_disruption_window,
        );
    }
    //ends here
    if let Some(blocks_json_output_path) = args.blocks_json_gz_output_path {
        blocks_json::write_blocks_json(&config.params, &consensus, &blocks_json_output_path);
    }

    if args.test_pruning {
        let hashes = topologically_ordered_hashes(&consensus, consensus.pruning_point(), false);
        let num_blocks = hashes.len();
        let num_txs = print_stats(&consensus, &hashes, args.delay, args.bps, config.ghostdag_k());
        info!("There are {num_blocks} blocks with {num_txs} transactions overall above the current pruning point");

        if args.retention_period_days.is_some() {
            let hashes_retention = topologically_ordered_hashes(&consensus, consensus.get_retention_period_root(), false);
            info!("There are {} blocks above the retention period root", hashes_retention.len());
        }

        consensus.validate_pruning_points(consensus.get_sink()).unwrap();

        // Test whether we can still retrieve a populated transaction given a txid and the accepting block daa score.
        for hash in hashes.iter().cloned() {
            if !consensus.is_chain_block(hash).unwrap() {
                // only chain blocks are worth checking the acceptance data of
                continue;
            }

            if let Ok(block_acceptance_data) = consensus.get_block_acceptance_data(hash) {
                block_acceptance_data.iter().for_each(|cbad| {
                    let block = consensus.get_block(hash).unwrap();
                    cbad.accepted_transactions.iter().for_each(|ate| {
                        assert!(
                            consensus
                                .get_transactions_by_accepting_daa_score(
                                    block.header.daa_score,
                                    Some(vec![ate.transaction_id]),
                                    TransactionType::SignableTransaction
                                )
                                .is_ok(),
                            "Expected to find find tx {} at accepted daa {} via get_populated_transaction",
                            ate.transaction_id,
                            block.header.daa_score
                        );
                    });
                });
            }
        }

        drop(consensus);
        return;
    }

    // Benchmark the DAG validation time
    let (_lifetime2, db2) = create_temp_db!(ConnBuilder::default().with_parallelism(num_cpus::get()).with_files_limit(default_fd));
    let (dummy_notification_sender, _) = unbounded();
    let notification_root = Arc::new(ConsensusNotificationRoot::new(dummy_notification_sender));
    let consensus2 = Arc::new(Consensus::new(
        db2,
        config.clone(),
        Default::default(),
        notification_root,
        Default::default(),
        Default::default(),
        unix_now(),
        Arc::new(MiningRules::default()),
    ));
    let handles2 = consensus2.run_processors();
    if args.headers_first {
        rt.block_on(validate(&consensus, &consensus2, &config, args.delay, args.bps, true));
    }
    rt.block_on(validate(&consensus, &consensus2, &config, args.delay, args.bps, false));
    consensus2.shutdown(handles2);
    if let Some(stop_perf_monitor) = stop_perf_monitor {
        _ = rt.block_on(stop_perf_monitor);
    }
    drop(consensus);
}

fn apply_args_to_consensus_params(args: &Args, params: &mut Params) {
    // We have no actual PoW in the simulation, so the true max is most reflective,
    // however we avoid the actual max since it is reserved for the DB prefix scheme
    params.max_block_level = BlockLevel::MAX - 1;

    // params.genesis.timestamp = 0;
    if args.testnet11 {
        info!(
            "Using kaspa-testnet-11 configuration (GHOSTDAG K={}, DAA window size={}, Median time window size={})",
            params.ghostdag_k(),
            params.difficulty_window_size,
            params.past_median_time_window_size,
        );
    } else {
        let max_delay = args.delay.max(NETWORK_DELAY_BOUND as f64);
        let k = u64::max(calculate_ghostdag_k(2.0 * max_delay * args.bps, 0.05), params.ghostdag_k() as u64);
        let k = u64::min(k, KType::MAX as u64) as KType; // Clamp to KType::MAX
        params.ghostdag_k = 20;
        params.mergeset_size_limit = k as u64 * 10;
        params.max_block_parents = u8::max((0.66 * k as f64) as u8, 10);
        params.target_time_per_block = (1000.0 / args.bps) as u64;
        params.merge_depth = (params.merge_depth as f64 * args.bps) as u64;
        params.coinbase_maturity = (params.coinbase_maturity as f64 * f64::max(1.0, args.bps * args.delay * 0.25)) as u64;

        if args.daa_legacy {
            // Scale DAA and median-time windows linearly with BPS
            params.crescendo_activation = ForkActivation::never();
            params.timestamp_deviation_tolerance = (params.timestamp_deviation_tolerance as f64 * args.bps) as u64;
            params.difficulty_window_size = (params.difficulty_window_size as f64 * args.bps) as usize;
        } else {
            // Use the new sampling algorithms
            params.crescendo_activation = ForkActivation::always();
            params.timestamp_deviation_tolerance = (600.0 * args.bps) as u64;
            params.past_median_time_sample_rate = (10.0 * args.bps) as u64;
            params.difficulty_sample_rate = (2.0 * args.bps) as u64;
        }

        info!("2Dλ={}, GHOSTDAG K={}, DAA window size={}", 2.0 * args.delay * args.bps, k, params.difficulty_window_size);
    }
    if args.test_pruning {
        params.pruning_proof_m = 16;
        params.min_difficulty_window_size = 16;
        params.timestamp_deviation_tolerance = 16;
        params.difficulty_window_size = params.difficulty_window_size.min(32);

        params.ghostdag_k = 20;
        params.finality_depth = 100 * 2;
        params.merge_depth = 64 * 2;
        params.mergeset_size_limit = 32 * 2;
        params.pruning_depth = 100 * 2 * 2 + 50;

        info!("Setting pruning depth to {:?}", params.pruning_depth());
    }
}

fn apply_args_to_perf_params(args: &Args, perf_params: &mut PerfParams) {
    if let Some(processors_pool_threads) = args.processors_threads {
        perf_params.block_processors_num_threads = processors_pool_threads;
    }
    if let Some(virtual_pool_threads) = args.virtual_threads {
        perf_params.virtual_processor_num_threads = virtual_pool_threads;
    }
}

async fn validate(src_consensus: &Consensus, dst_consensus: &Consensus, params: &Params, delay: f64, bps: f64, header_only: bool) {
    let hashes = topologically_ordered_hashes(src_consensus, params.genesis.hash, false);
    let num_blocks = hashes.len();
    let num_txs = print_stats(src_consensus, &hashes, delay, bps, params.ghostdag_k());
    if header_only {
        info!("Validating {num_blocks} headers...");
    } else {
        info!("Validating {num_blocks} blocks with {num_txs} transactions overall...");
    }

    let start = std::time::Instant::now();
    let chunks = hashes.into_iter().chunks(1000);
    let mut iter = chunks.into_iter();
    let mut chunk = iter.next().unwrap();
    let mut prev_joins = submit_chunk(src_consensus, dst_consensus, &mut chunk, header_only);

    for (i, mut chunk) in iter.enumerate() {
        let current_joins = submit_chunk(src_consensus, dst_consensus, &mut chunk, header_only);
        let statuses = try_join_all(prev_joins).await.unwrap();
        trace!("Validated chunk {}", i);
        if header_only {
            assert!(statuses.iter().all(|s| s.is_header_only()));
        } else {
            assert!(statuses.iter().all(|s| s.is_utxo_valid_or_pending()));
        }
        prev_joins = current_joins;
    }

    let statuses = try_join_all(prev_joins).await.unwrap();
    if header_only {
        assert!(statuses.iter().all(|s| s.is_header_only()));
    } else {
        assert!(statuses.iter().all(|s| s.is_utxo_valid_or_pending()));
    }

    // Assert that at least one body tip was resolved with valid UTXO
    assert!(dst_consensus.body_tips().iter().copied().any(|h| dst_consensus.block_status(h) == BlockStatus::StatusUTXOValid));
    let elapsed = start.elapsed();
    info!(
        "Total validation time: {:?}, {} processing rate: {:.2} (b/s), transaction processing rate: {:.2} (t/s)",
        elapsed,
        if header_only { "header" } else { "block" },
        num_blocks as f64 / elapsed.as_secs_f64(),
        num_txs as f64 / elapsed.as_secs_f64(),
    );
}

fn submit_chunk(
    src_consensus: &Consensus,
    dst_consensus: &Consensus,
    chunk: &mut impl Iterator<Item = Hash>,
    header_only: bool,
) -> Vec<impl Future<Output = BlockProcessResult<BlockStatus>> + 'static> {
    let mut futures = Vec::new();
    for hash in chunk {
        let block = Block::from_arcs(
            src_consensus.headers_store.get_header(hash).unwrap(),
            if header_only { Default::default() } else { src_consensus.block_transactions_store.get(hash).unwrap() },
        );
        let f = dst_consensus.validate_and_insert_block(block).virtual_state_task;
        futures.push(f);
    }
    futures
}

pub(crate) fn topologically_ordered_hashes(src_consensus: &Consensus, genesis_hash: Hash, include_genesis: bool) -> Vec<Hash> {
    let mut queue: VecDeque<Hash> = std::iter::once(genesis_hash).collect();
    let mut visited = BlockHashSet::new();
    let mut vec = if include_genesis { vec![genesis_hash] } else { Vec::new() };
    let relations = src_consensus.relations_store.read();
    while let Some(current) = queue.pop_front() {
        for child in relations.get_children(current).unwrap().read().iter() {
            if visited.insert(*child) {
                queue.push_back(*child);
                vec.push(*child);
            }
        }
    }
    vec.sort_by_cached_key(|&h| src_consensus.headers_store.get_timestamp(h).unwrap());
    vec
}

fn print_stats(src_consensus: &Consensus, hashes: &[Hash], delay: f64, bps: f64, k: KType) -> usize {
    let blues_mean = hashes.iter().map(|&h| src_consensus.ghostdag_store.get_data(h).unwrap().mergeset_blues.len()).sum::<usize>()
        as f64
        / hashes.len() as f64;
    let reds_mean = hashes.iter().map(|&h| src_consensus.ghostdag_store.get_data(h).unwrap().mergeset_reds.len()).sum::<usize>()
        as f64
        / hashes.len() as f64;
    let parents_mean = hashes.iter().map(|&h| src_consensus.headers_store.get_header(h).unwrap().direct_parents().len()).sum::<usize>()
        as f64
        / hashes.len() as f64;
    let num_txs = hashes.iter().map(|&h| src_consensus.block_transactions_store.get(h).unwrap().len()).sum::<usize>();
    let txs_mean = num_txs as f64 / hashes.len() as f64;
    info!("[DELAY={delay}, BPS={bps}, GHOSTDAG K={k}]");
    info!("[Average stats of generated DAG] blues: {blues_mean}, reds: {reds_mean}, parents: {parents_mean}, txs: {txs_mean}");
    num_txs
}
//code for convergence analysis
fn analyze_convergence_metrics(consensus: &Consensus, genesis_hash: Hash) -> ConvergenceResults {
    let mut blue_sets = HashMap::new();
    let mut stabilization_times = Vec::new();
    let mut blue_scores = Vec::new();
    let mut red_ratios = Vec::new();
    let mut competing_tips_count = 0;

    // Traverse from genesis to sink
    let hashes = topologically_ordered_hashes(&*consensus, genesis_hash, false);

    for (i, &hash) in hashes.iter().enumerate() {
        let ghostdag_data = consensus.ghostdag_store.get_data(hash).unwrap();

        // Track blue set for stabilization
        let blue_set: BTreeSet<Hash> = ghostdag_data.mergeset_blues.iter().cloned().collect();

        if let Some(prev_index) = blue_sets.get(&blue_set) {
            stabilization_times.push(i - prev_index);
        }
        blue_sets.insert(blue_set, i);

        // Track blue score for variance
        blue_scores.push(ghostdag_data.blue_score);

        // Calculate red block ratio
        let total_blocks = ghostdag_data.mergeset_blues.len() + ghostdag_data.mergeset_reds.len();
        if total_blocks > 0 {
            red_ratios.push(ghostdag_data.mergeset_reds.len() as f64 / total_blocks as f64);
        }

        // Detect competing tips (multiple blocks at similar blue scores)
        if i > 0 {
            let prev_score = blue_scores[i - 1];
            let current_score = ghostdag_data.blue_score;
            if current_score <= prev_score + 1 {
                competing_tips_count += 1;
            }
        }
    }

    // Calculate metrics
    let avg_stabilization = if stabilization_times.is_empty() {
        0.0
    } else {
        stabilization_times.iter().sum::<usize>() as f64 / stabilization_times.len() as f64
    };

    let blue_score_variance = if blue_scores.is_empty() {
        0.0
    } else {
        let mean = blue_scores.iter().sum::<u64>() as f64 / blue_scores.len() as f64;
        blue_scores
            .iter()
            .map(|&x| {
                let diff = x as f64 - mean;
                diff * diff
            })
            .sum::<f64>()
            / blue_scores.len() as f64
    };

    let avg_red_ratio = if red_ratios.is_empty() { 0.0 } else { red_ratios.iter().sum::<f64>() / red_ratios.len() as f64 };

    info!("[ Convergence Analysis]");
    info!("Average stabilization time: {:.2} blocks", avg_stabilization);
    info!("Blue score variance: {:.2}", blue_score_variance);
    info!("Average red block ratio: {:.3}", avg_red_ratio);
    info!("Competing tips detected: {}", competing_tips_count);
    info!("Total blocks analyzed: {}", hashes.len());

    ConvergenceResults {
        avg_stabilization_time: avg_stabilization,
        blue_score_variance,
        total_blocks: hashes.len(),
        red_block_ratio: avg_red_ratio,
        competing_tips: competing_tips_count,
    }
}

// Update the struct to include new metrics
struct ConvergenceResults {
    avg_stabilization_time: f64,
    blue_score_variance: f64,
    total_blocks: usize,
    red_block_ratio: f64,
    competing_tips: u64,
}

fn analyze_quantitative_dynamics(consensus: &Consensus, genesis_hash: Hash) -> DynamicsResults {
    let hashes = topologically_ordered_hashes(&*consensus, genesis_hash, false);

    let mut total_blocks = 0;
    let mut blue_blocks = 0;
    let mut red_blocks = 0;
    let mut anticone_sizes = Vec::new();
    let mut blue_scores = Vec::new();
    let mut dag_widths = Vec::new();
    let mut orphan_blocks = 0;

    for (i, &hash) in hashes.iter().enumerate() {
        let ghostdag_data = consensus.ghostdag_store.get_data(hash).unwrap();

        // Count blue/red blocks
        blue_blocks += ghostdag_data.mergeset_blues.len();
        red_blocks += ghostdag_data.mergeset_reds.len();
        total_blocks += ghostdag_data.mergeset_size();

        // Calculate anticone size using traversal manager
        let _tips = vec![hash];
        let anticone = consensus.get_anticone(hash).unwrap();
        anticone_sizes.push(anticone.len());

        // Track blue scores for growth rate
        blue_scores.push(ghostdag_data.blue_score);

        // Calculate DAG width (blocks at similar height)
        let timestamp = consensus.headers_store.get_timestamp(hash).unwrap();
        let same_height_blocks = hashes
            .iter()
            .filter(|&&h| {
                let h_timestamp = consensus.headers_store.get_timestamp(h).unwrap();
                (h_timestamp as i64 - timestamp as i64).abs() < 1000 // Within 1 second  
            })
            .count();
        dag_widths.push(same_height_blocks);

        // Detect orphan blocks (blocks not in any mergeset)
        if i > 0 && ghostdag_data.mergeset_size() == 1 {
            orphan_blocks += 1;
        }
    }

    let blue_ratio = blue_blocks as f64 / total_blocks as f64;
    let red_ratio = red_blocks as f64 / total_blocks as f64;
    let avg_anticone = anticone_sizes.iter().sum::<usize>() as f64 / anticone_sizes.len() as f64;
    let max_anticone = anticone_sizes.iter().max().unwrap_or(&0);

    // Calculate blue score growth rate
    let blue_score_growth = if blue_scores.len() > 1 {
        (blue_scores.last().unwrap() - blue_scores.first().unwrap()) as f64 / blue_scores.len() as f64
    } else {
        0.0
    };

    let avg_dag_width = dag_widths.iter().sum::<usize>() as f64 / dag_widths.len() as f64;
    let orphan_fraction = orphan_blocks as f64 / total_blocks as f64;

    info!("[Quantitative Blue/Red Dynamics]");
    info!("Total blocks: {}", total_blocks);
    info!("Blue blocks: {} ({:.2}%)", blue_blocks, blue_ratio * 100.0);
    info!("Red blocks: {} ({:.2}%)", red_blocks, red_ratio * 100.0);
    info!("Average anticone size: {:.2}", avg_anticone);
    info!("Max anticone size: {}", max_anticone);
    info!("Blue score growth rate: {:.2} blocks/block", blue_score_growth);
    info!("Average DAG width: {:.2}", avg_dag_width);
    info!("Orphan fraction: {:.2}%", orphan_fraction * 100.0);

    DynamicsResults {
        total_blocks,
        blue_blocks,
        red_blocks,
        blue_ratio,
        red_ratio,
        avg_anticone_size: avg_anticone,
        max_anticone_size: *max_anticone,
        blue_score_growth,
        avg_dag_width,
        orphan_fraction,
    }
}

struct DynamicsResults {
    total_blocks: usize,
    blue_blocks: usize,
    red_blocks: usize,
    blue_ratio: f64,
    red_ratio: f64,
    avg_anticone_size: f64,
    max_anticone_size: usize,
    blue_score_growth: f64,
    avg_dag_width: f64,
    orphan_fraction: f64,
}

struct AdvantageSummary {
    samples: usize,
    first_advantage: i64,
    final_advantage: i64,
    max_advantage: i64,
    min_advantage: i64,
    average_advantage: f64,
    average_absolute_advantage: f64,
    advantage_std_dev: f64,
    net_advantage_change: i64,
    average_advantage_step: f64,
    positive_advantage_fraction: f64,
    negative_advantage_fraction: f64,
    sign_changes: usize,
    longest_positive_streak: usize,
    longest_negative_streak: usize,
    max_upward_jump: i64,
    max_downward_jump: i64,
}
fn analyze_advantage_samples(metrics: &SharedAdversarialMetrics) -> Option<AdvantageSummary> {
    let guard = metrics.lock().ok()?;
    let samples = &guard.advantage_samples;
    if samples.is_empty() {
        return None;
    }

    let first_advantage = samples.first()?.advantage;
    let final_advantage = samples.last()?.advantage;
    let max_advantage = samples.iter().map(|s| s.advantage).max().unwrap_or(0);
    let min_advantage = samples.iter().map(|s| s.advantage).min().unwrap_or(0);

    let sum_advantage: i64 = samples.iter().map(|s| s.advantage).sum();
    let average_advantage = sum_advantage as f64 / samples.len() as f64;

    let sum_abs_advantage: i64 = samples.iter().map(|s| s.advantage.abs()).sum();
    let average_absolute_advantage = sum_abs_advantage as f64 / samples.len() as f64;

    let variance = samples
        .iter()
        .map(|s| {
            let diff = s.advantage as f64 - average_advantage;
            diff * diff
        })
        .sum::<f64>()
        / samples.len() as f64;
    let advantage_std_dev = variance.sqrt();

    let positive_count = samples.iter().filter(|s| s.advantage > 0).count();
    let negative_count = samples.iter().filter(|s| s.advantage < 0).count();

    let net_advantage_change = final_advantage - first_advantage;
    let average_advantage_step = if samples.len() > 1 { net_advantage_change as f64 / (samples.len() - 1) as f64 } else { 0.0 };

    let mut sign_changes = 0usize;
    let mut longest_positive_streak = 0usize;
    let mut longest_negative_streak = 0usize;
    let mut current_positive_streak = 0usize;
    let mut current_negative_streak = 0usize;

    let mut max_upward_jump = i64::MIN;
    let mut max_downward_jump = i64::MAX;

    for window in samples.windows(2) {
        let prev = window[0].advantage;
        let curr = window[1].advantage;

        let delta = curr - prev;
        if delta > max_upward_jump {
            max_upward_jump = delta;
        }
        if delta < max_downward_jump {
            max_downward_jump = delta;
        }

        let prev_sign = prev.signum();
        let curr_sign = curr.signum();
        if prev_sign != 0 && curr_sign != 0 && prev_sign != curr_sign {
            sign_changes += 1;
        }
    }

    for sample in samples {
        if sample.advantage > 0 {
            current_positive_streak += 1;
            current_negative_streak = 0;
        } else if sample.advantage < 0 {
            current_negative_streak += 1;
            current_positive_streak = 0;
        } else {
            current_positive_streak = 0;
            current_negative_streak = 0;
        }

        if current_positive_streak > longest_positive_streak {
            longest_positive_streak = current_positive_streak;
        }
        if current_negative_streak > longest_negative_streak {
            longest_negative_streak = current_negative_streak;
        }
    }

    if samples.len() < 2 {
        max_upward_jump = 0;
        max_downward_jump = 0;
    }

    Some(AdvantageSummary {
        samples: samples.len(),
        first_advantage,
        final_advantage,
        max_advantage,
        min_advantage,
        average_advantage,
        average_absolute_advantage,
        advantage_std_dev,
        net_advantage_change,
        average_advantage_step,
        positive_advantage_fraction: positive_count as f64 / samples.len() as f64,
        negative_advantage_fraction: negative_count as f64 / samples.len() as f64,
        sign_changes,
        longest_positive_streak,
        longest_negative_streak,
        max_upward_jump,
        max_downward_jump,
    })
}

fn log_advantage_summary(metrics: &SharedAdversarialMetrics) {
    if let Some(summary) = analyze_advantage_samples(metrics) {
        info!("[Adversarial Advantage Analysis]");
        info!("Advantage samples: {}", summary.samples);
        info!("First advantage (wA - wH): {}", summary.first_advantage);
        info!("Final advantage (wA - wH): {}", summary.final_advantage);
        info!("Max advantage: {}", summary.max_advantage);
        info!("Min advantage: {}", summary.min_advantage);
        info!("Average advantage: {:.3}", summary.average_advantage);
        info!("Average absolute advantage: {:.3}", summary.average_absolute_advantage);
        info!("Advantage std. dev.: {:.3}", summary.advantage_std_dev);
        info!("Net advantage change: {}", summary.net_advantage_change);
        info!("Average advantage step: {:.3}", summary.average_advantage_step);
        info!("Positive advantage fraction: {:.3}", summary.positive_advantage_fraction);
        info!("Negative advantage fraction: {:.3}", summary.negative_advantage_fraction);
        info!("Sign changes: {}", summary.sign_changes);
        info!("Longest positive streak: {}", summary.longest_positive_streak);
        info!("Longest negative streak: {}", summary.longest_negative_streak);
        info!("Max upward jump: {}", summary.max_upward_jump);
        info!("Max downward jump: {}", summary.max_downward_jump);
    } else {
        warn!("No adversarial advantage samples were recorded");
    }
}
struct AttackEventSummary {
    total_events: usize,
    private_tip_extended: usize,
    withheld_created: usize,
    withheld_released: usize,
    burst_release_event_rows: usize,
    burst_release_windows: usize,
    total_burst_released_blocks: usize,
    max_burst_size: usize,
    average_burst_size: f64,
    adversarial_event_count: usize,
}

fn summarize_attack_events(metrics: &SharedAdversarialMetrics) -> Option<AttackEventSummary> {
    use simulator::adversarial_metrics::AttackEventKind;

    let guard = metrics.lock().ok()?;
    if guard.events.is_empty() {
        return None;
    }

    let mut private_tip_extended = 0;
    let mut withheld_created = 0;
    let mut withheld_released = 0;
    let mut burst_release_event_rows = 0;
    let mut adversarial_event_count = 0;

    let mut burst_release_windows = 0;
    let mut total_burst_released_blocks = 0;
    let mut max_burst_size = 0;

    let mut last_burst_key: Option<(u64, u64, usize)> = None;

    for event in &guard.events {
        if event.is_adversarial {
            adversarial_event_count += 1;
        }

        match &event.kind {
            AttackEventKind::PrivateTipExtended => private_tip_extended += 1,
            AttackEventKind::WithheldBlockCreated => withheld_created += 1,
            AttackEventKind::WithheldBlockReleased => withheld_released += 1,
            AttackEventKind::BurstReleased { released_count } => {
                burst_release_event_rows += 1;

                let burst_key = (event.miner_id, event.sim_time_ms, *released_count);
                if last_burst_key != Some(burst_key) {
                    burst_release_windows += 1;
                    total_burst_released_blocks += *released_count;
                    max_burst_size = max_burst_size.max(*released_count);
                    last_burst_key = Some(burst_key);
                }
            }
        }
    }

    let average_burst_size =
        if burst_release_windows > 0 { total_burst_released_blocks as f64 / burst_release_windows as f64 } else { 0.0 };

    Some(AttackEventSummary {
        total_events: guard.events.len(),
        private_tip_extended,
        withheld_created,
        withheld_released,
        burst_release_event_rows,
        burst_release_windows,
        total_burst_released_blocks,
        max_burst_size,
        average_burst_size,
        adversarial_event_count,
    })
}

fn log_attack_event_summary(metrics: &SharedAdversarialMetrics) {
    if let Some(summary) = summarize_attack_events(metrics) {
        info!("[Attack Event Summary]");
        info!("Total attack events: {}", summary.total_events);
        info!("Adversarial event count: {}", summary.adversarial_event_count);
        info!("Private tip extended: {}", summary.private_tip_extended);
        info!("Withheld block created: {}", summary.withheld_created);
        info!("Withheld block released: {}", summary.withheld_released);
        info!("Burst release event rows: {}", summary.burst_release_event_rows);
        info!("Burst release windows: {}", summary.burst_release_windows);
        info!("Actual total blocks released in bursts: {}", summary.total_burst_released_blocks);
        info!("Average burst size: {:.2}", summary.average_burst_size);
        info!("Max burst size: {}", summary.max_burst_size);
    } else {
        warn!("No attack events were recorded");
    }
}

struct FreeloadingBoundSummary {
    candidates: usize,
    evaluated_candidates: usize,
    skipped_candidates: usize,
    violations: usize,
    max_overshoot: i64,
    worst_candidate_block: Option<Hash>,
    average_release_score_gain: f64,
    bound_value: f64,
}

fn analyze_freeloading_bound(
    consensus: &Consensus,
    metrics: &SharedAdversarialMetrics,
    k: KType,
    bound_factor: f64,
) -> Option<FreeloadingBoundSummary> {
    use simulator::adversarial_metrics::AttackEventKind;

    let guard = metrics.lock().ok()?;
    if guard.events.is_empty() {
        return None;
    }

    let mut candidates = 0usize;
    let mut evaluated_candidates = 0usize;
    let mut skipped_candidates = 0usize;
    let mut violations = 0usize;
    let mut max_overshoot = i64::MIN;
    let mut worst_candidate_block = None;
    let mut total_release_score_gain = 0i64;

    let bound_value = bound_factor * k as f64;

    for event in &guard.events {
        let is_release_event = matches!(event.kind, AttackEventKind::WithheldBlockReleased | AttackEventKind::BurstReleased { .. });

        if !event.is_adversarial || !is_release_event {
            continue;
        }

        candidates += 1;

        let Some(reference_block) = event.selected_parent else {
            skipped_candidates += 1;
            continue;
        };

        let reference_score = match consensus.ghostdag_store.get_data(reference_block) {
            Ok(data) => data.blue_score as i64,
            Err(_) => {
                skipped_candidates += 1;
                continue;
            }
        };

        let release_score = match consensus.ghostdag_store.get_data(event.block_hash) {
            Ok(data) => data.blue_score as i64,
            Err(_) => event.blue_score as i64,
        };

        evaluated_candidates += 1;

        let score_gain = release_score - reference_score;
        total_release_score_gain += score_gain;

        let allowed_upper_bound = reference_score as f64 + bound_value;
        let overshoot = release_score - allowed_upper_bound.floor() as i64;

        if overshoot > 0 {
            violations += 1;
            if overshoot > max_overshoot {
                max_overshoot = overshoot;
                worst_candidate_block = Some(event.block_hash);
            }
        }
    }

    if max_overshoot == i64::MIN {
        max_overshoot = 0;
    }

    let average_release_score_gain =
        if evaluated_candidates > 0 { total_release_score_gain as f64 / evaluated_candidates as f64 } else { 0.0 };

    Some(FreeloadingBoundSummary {
        candidates,
        evaluated_candidates,
        skipped_candidates,
        violations,
        max_overshoot,
        worst_candidate_block,
        average_release_score_gain,
        bound_value,
    })
}

fn log_freeloading_bound_summary(consensus: &Consensus, metrics: &SharedAdversarialMetrics, k: KType, bound_factor: f64) {
    if let Some(summary) = analyze_freeloading_bound(consensus, metrics, k, bound_factor) {
        info!("[Freeloading Bound Analysis]");
        info!("Freeloading candidates: {}", summary.candidates);
        info!("Evaluated candidates: {}", summary.evaluated_candidates);
        info!("Skipped candidates: {}", summary.skipped_candidates);
        info!("Bound used: score(C) <= score(B) + {:.2}", summary.bound_value);
        info!("Average release score gain: {:.3}", summary.average_release_score_gain);
        info!("Freeloading bound violations: {}", summary.violations);
        info!("Max overshoot above bound: {}", summary.max_overshoot);

        if let Some(hash) = summary.worst_candidate_block {
            info!("Worst violating candidate block: {}", hash);
        }
    } else {
        warn!("No freeloading candidates were recorded");
    }
}
struct SafetyLivenessSummary {
    total_blocks: usize,
    chain_blocks: usize,
    non_chain_blocks: usize,
    confirmed_chain_blocks: usize,
    near_frontier_non_chain_blocks: usize,
    total_transactions: usize,
    confirmed_transactions: usize,
    chain_block_fraction: f64,
    confirmed_block_fraction: f64,
    confirmed_transaction_fraction: f64,
    average_confirmation_margin: f64,
    minimum_confirmation_margin: u64,
    sink_blue_score: u64,
    confirmation_depth: u64,
}

fn analyze_safety_liveness(consensus: &Consensus, genesis_hash: Hash, confirmation_depth: u64) -> Option<SafetyLivenessSummary> {
    let hashes = topologically_ordered_hashes(consensus, genesis_hash, false);
    if hashes.is_empty() {
        return None;
    }

    let sink = consensus.get_sink();
    let sink_blue_score = consensus.ghostdag_store.get_data(sink).ok()?.blue_score;

    let mut total_blocks = 0usize;
    let mut chain_blocks = 0usize;
    let mut non_chain_blocks = 0usize;
    let mut confirmed_chain_blocks = 0usize;
    let mut near_frontier_non_chain_blocks = 0usize;

    let mut total_transactions = 0usize;
    let mut confirmed_transactions = 0usize;

    let mut confirmation_margins = Vec::new();

    for &hash in &hashes {
        total_blocks += 1;

        let tx_count = consensus.block_transactions_store.get(hash).ok().map(|txs| txs.len()).unwrap_or(0);
        total_transactions += tx_count;

        let blue_score = match consensus.ghostdag_store.get_data(hash) {
            Ok(data) => data.blue_score,
            Err(_) => continue,
        };

        let is_chain_block = consensus.is_chain_block(hash).unwrap_or(false);

        if is_chain_block {
            chain_blocks += 1;

            let confirmation_margin = sink_blue_score.saturating_sub(blue_score);
            confirmation_margins.push(confirmation_margin);

            if confirmation_margin >= confirmation_depth {
                confirmed_chain_blocks += 1;
                confirmed_transactions += tx_count;
            }
        } else {
            non_chain_blocks += 1;

            let frontier_gap = sink_blue_score.saturating_sub(blue_score);
            if frontier_gap < confirmation_depth {
                near_frontier_non_chain_blocks += 1;
            }
        }
    }

    let chain_block_fraction = if total_blocks > 0 { chain_blocks as f64 / total_blocks as f64 } else { 0.0 };

    let confirmed_block_fraction = if chain_blocks > 0 { confirmed_chain_blocks as f64 / chain_blocks as f64 } else { 0.0 };

    let confirmed_transaction_fraction =
        if total_transactions > 0 { confirmed_transactions as f64 / total_transactions as f64 } else { 0.0 };

    let average_confirmation_margin = if confirmation_margins.is_empty() {
        0.0
    } else {
        confirmation_margins.iter().sum::<u64>() as f64 / confirmation_margins.len() as f64
    };

    let minimum_confirmation_margin = confirmation_margins.into_iter().min().unwrap_or(0);

    Some(SafetyLivenessSummary {
        total_blocks,
        chain_blocks,
        non_chain_blocks,
        confirmed_chain_blocks,
        near_frontier_non_chain_blocks,
        total_transactions,
        confirmed_transactions,
        chain_block_fraction,
        confirmed_block_fraction,
        confirmed_transaction_fraction,
        average_confirmation_margin,
        minimum_confirmation_margin,
        sink_blue_score,
        confirmation_depth,
    })
}

fn log_safety_liveness_summary(consensus: &Consensus, genesis_hash: Hash, confirmation_depth: u64) {
    if let Some(summary) = analyze_safety_liveness(consensus, genesis_hash, confirmation_depth) {
        info!("[Safety/Liveness Analysis]");
        info!("Confirmation depth: {}", summary.confirmation_depth);
        info!("Sink blue score: {}", summary.sink_blue_score);
        info!("Total blocks: {}", summary.total_blocks);
        info!("Chain blocks: {} ({:.3})", summary.chain_blocks, summary.chain_block_fraction);
        info!("Non-chain blocks: {}", summary.non_chain_blocks);
        info!("Confirmed chain blocks: {} ({:.3} of chain blocks)", summary.confirmed_chain_blocks, summary.confirmed_block_fraction);
        info!("Near-frontier non-chain blocks: {}", summary.near_frontier_non_chain_blocks);
        info!("Total transactions: {}", summary.total_transactions);
        info!("Confirmed transactions: {} ({:.3})", summary.confirmed_transactions, summary.confirmed_transaction_fraction);
        info!("Average confirmation margin: {:.3}", summary.average_confirmation_margin);
        info!("Minimum confirmation margin: {}", summary.minimum_confirmation_margin);
    } else {
        warn!("Safety/liveness analysis could not be computed");
    }
}

struct HourglassRecoverySummary {
    candidates: usize,
    disrupted_candidates: usize,
    undisrupted_candidates: usize,
    average_recovery_blue_score: f64,
    max_recovery_blue_score: u64,
    average_candidate_anticone: f64,
    max_candidate_anticone: usize,
    sink_blue_score: u64,
}

fn analyze_hourglass_recovery(
    consensus: &Consensus,
    genesis_hash: Hash,
    metrics: &SharedAdversarialMetrics,
    anticone_threshold: usize,
    min_confirmation_margin: u64,
    disruption_window: u64,
) -> Option<HourglassRecoverySummary> {
    use simulator::adversarial_metrics::AttackEventKind;

    let hashes = topologically_ordered_hashes(consensus, genesis_hash, false);
    if hashes.is_empty() {
        return None;
    }

    let sink = consensus.get_sink();
    let sink_blue_score = consensus.ghostdag_store.get_data(sink).ok()?.blue_score;

    let guard = metrics.lock().ok()?;

    let release_events = guard
        .events
        .iter()
        .filter(|event| {
            event.is_adversarial
                && matches!(event.kind, AttackEventKind::WithheldBlockReleased | AttackEventKind::BurstReleased { .. })
        })
        .collect::<Vec<_>>();

    let mut candidates = 0usize;
    let mut disrupted_candidates = 0usize;
    let mut undisrupted_candidates = 0usize;

    let mut recovery_values = Vec::new();
    let mut candidate_anticones = Vec::new();

    for &hash in &hashes {
        let blue_score = match consensus.ghostdag_store.get_data(hash) {
            Ok(data) => data.blue_score,
            Err(_) => continue,
        };

        let confirmation_margin = sink_blue_score.saturating_sub(blue_score);
        if confirmation_margin < min_confirmation_margin {
            continue;
        }

        let anticone_size = match consensus.get_anticone(hash) {
            Ok(anticone) => anticone.len(),
            Err(_) => continue,
        };

        if anticone_size > anticone_threshold {
            continue;
        }

        candidates += 1;
        candidate_anticones.push(anticone_size);

        let disrupted = release_events.iter().any(|event| {
            let release_blue_score = event.blue_score;
            release_blue_score >= blue_score && release_blue_score.saturating_sub(blue_score) <= disruption_window
        });

        if disrupted {
            disrupted_candidates += 1;
            recovery_values.push(confirmation_margin);
        } else {
            undisrupted_candidates += 1;
        }
    }

    let average_recovery_blue_score =
        if recovery_values.is_empty() { 0.0 } else { recovery_values.iter().sum::<u64>() as f64 / recovery_values.len() as f64 };

    let max_recovery_blue_score = recovery_values.into_iter().max().unwrap_or(0);

    let average_candidate_anticone = if candidate_anticones.is_empty() {
        0.0
    } else {
        candidate_anticones.iter().sum::<usize>() as f64 / candidate_anticones.len() as f64
    };

    let max_candidate_anticone = candidate_anticones.into_iter().max().unwrap_or(0);

    Some(HourglassRecoverySummary {
        candidates,
        disrupted_candidates,
        undisrupted_candidates,
        average_recovery_blue_score,
        max_recovery_blue_score,
        average_candidate_anticone,
        max_candidate_anticone,
        sink_blue_score,
    })
}

fn log_hourglass_recovery_summary(
    consensus: &Consensus,
    genesis_hash: Hash,
    metrics: &SharedAdversarialMetrics,
    anticone_threshold: usize,
    min_confirmation_margin: u64,
    disruption_window: u64,
) {
    if let Some(summary) =
        analyze_hourglass_recovery(consensus, genesis_hash, metrics, anticone_threshold, min_confirmation_margin, disruption_window)
    {
        info!("[Hourglass Recovery Analysis]");
        info!("Sink blue score: {}", summary.sink_blue_score);
        info!("Hourglass candidates: {}", summary.candidates);
        info!("Disrupted candidates: {}", summary.disrupted_candidates);
        info!("Undisrupted candidates: {}", summary.undisrupted_candidates);
        info!("Average candidate anticone: {:.3}", summary.average_candidate_anticone);
        info!("Max candidate anticone: {}", summary.max_candidate_anticone);
        info!("Average recovery (blue-score margin): {:.3}", summary.average_recovery_blue_score);
        info!("Max recovery (blue-score margin): {}", summary.max_recovery_blue_score);
    } else {
        warn!("Hourglass recovery analysis could not be computed");
    }
}

fn export_attack_events_csv(metrics: &SharedAdversarialMetrics, output_path: &str) {
    use std::io::Write;

    let guard = match metrics.lock() {
        Ok(g) => g,
        Err(_) => {
            warn!("Failed to lock adversarial metrics for attack-event CSV export");
            return;
        }
    };

    let mut file = match std::fs::File::create(output_path) {
        Ok(f) => f,
        Err(e) => {
            warn!("Failed to create attack-event CSV at {}: {}", output_path, e);
            return;
        }
    };

    if writeln!(file, "sim_time_ms,miner_id,is_adversarial,block_hash,blue_score,selected_parent,event_kind,released_count").is_err() {
        warn!("Failed writing attack-event CSV header to {}", output_path);
        return;
    }

    for event in &guard.events {
        let selected_parent = event.selected_parent.map(|h| h.to_string()).unwrap_or_else(|| "".to_string());

        if writeln!(
            file,
            "{},{},{},{},{},{},{},{}",
            event.sim_time_ms,
            event.miner_id,
            event.is_adversarial,
            event.block_hash,
            event.blue_score,
            selected_parent,
            event.kind.as_str(),
            event.kind.released_count(),
        )
        .is_err()
        {
            warn!("Failed writing attack-event CSV row to {}", output_path);
            return;
        }
    }

    info!("Wrote attack-event CSV to {}", output_path);
}
fn export_adversarial_metrics_csv(metrics: &SharedAdversarialMetrics, output_path: &str) {
    use std::io::Write;

    let guard = match metrics.lock() {
        Ok(g) => g,
        Err(_) => {
            warn!("Failed to lock adversarial metrics for CSV export");
            return;
        }
    };

    let mut file = match std::fs::File::create(output_path) {
        Ok(f) => f,
        Err(e) => {
            warn!("Failed to create adversarial metrics CSV at {}: {}", output_path, e);
            return;
        }
    };

    if writeln!(file, "sim_time_ms,block_hash,honest_blue_score,attacker_blue_score,advantage").is_err() {
        warn!("Failed writing CSV header to {}", output_path);
        return;
    }

    for sample in &guard.advantage_samples {
        if writeln!(
            file,
            "{},{},{},{},{}",
            sample.sim_time_ms, sample.block_hash, sample.honest_blue_score, sample.attacker_blue_score, sample.advantage
        )
        .is_err()
        {
            warn!("Failed writing adversarial metrics row to {}", output_path);
            return;
        }
    }

    info!("Wrote adversarial metrics CSV to {}", output_path);
}
fn export_dag_topology_csv(consensus: &Consensus, genesis_hash: Hash, output_path: &str, include_genesis: bool) {
    use std::io::Write;

    if let Some(parent_dir) = std::path::Path::new(output_path).parent() {
        if let Err(e) = std::fs::create_dir_all(parent_dir) {
            warn!("Failed to create DAG topology output directory {:?}: {}", parent_dir, e);
            return;
        }
    }

    let hashes = topologically_ordered_hashes(consensus, genesis_hash, include_genesis);

    let mut file = match std::fs::File::create(output_path) {
        Ok(f) => f,
        Err(e) => {
            warn!("Failed to create DAG topology CSV at {}: {}", output_path, e);
            return;
        }
    };

    if writeln!(file, "timestamp,block_id,parent_ids,parent_count,blue_score,tx_count").is_err() {
        warn!("Failed writing DAG topology CSV header to {}", output_path);
        return;
    }

    for hash in hashes {
        let header = match consensus.headers_store.get_header(hash) {
            Ok(header) => header,
            Err(e) => {
                warn!("Failed reading header for block {}: {}", hash, e);
                continue;
            }
        };

        let parent_ids_vec: Vec<String> = header.direct_parents().iter().map(|parent| parent.to_string()).collect();

        let parent_ids = parent_ids_vec.join("|");

        let timestamp = consensus.headers_store.get_timestamp(hash).unwrap_or_default();

        let blue_score = consensus.ghostdag_store.get_data(hash).map(|data| data.blue_score).unwrap_or_default();

        let tx_count = consensus.block_transactions_store.get(hash).map(|txs| txs.len()).unwrap_or_default();

        if writeln!(file, "{},{},\"{}\",{},{},{}", timestamp, hash, parent_ids, parent_ids_vec.len(), blue_score, tx_count).is_err() {
            warn!("Failed writing DAG topology row to {}", output_path);
            return;
        }
    }

    info!("Wrote DAG topology CSV to {}", output_path);
}

fn tx_snapshot_csv_escape(value: &str) -> String {
    if value.contains(',') || value.contains('"') || value.contains('\n') || value.contains('\r') {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_string()
    }
}

fn export_tx_order_snapshots_csv(consensus: &Consensus, genesis_hash: Hash, output_path: &str, include_genesis: bool) {
    use std::io::Write;

    if let Some(parent_dir) = std::path::Path::new(output_path).parent() {
        if let Err(e) = std::fs::create_dir_all(parent_dir) {
            warn!("Failed to create tx-order snapshot output directory {:?}: {}", parent_dir, e);
            return;
        }
    }

    let frame_step = std::env::var("TX_ORDER_FRAME_STEP")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(25);

    let finality_depth = std::env::var("TX_ORDER_FINALITY_DEPTH")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(20);

    let hashes = topologically_ordered_hashes(consensus, genesis_hash, include_genesis);

    let mut file = match std::fs::File::create(output_path) {
        Ok(file) => file,
        Err(e) => {
            warn!("Failed creating tx-order snapshot CSV {}: {}", output_path, e);
            return;
        }
    };

    if let Err(e) = writeln!(
        file,
        "frame_index,frame_id,timestamp,tx_id,current_order_rank,is_final,block_id"
    ) {
        warn!("Failed writing tx-order snapshot header to {}: {}", output_path, e);
        return;
    }

    let mut frame_ends: Vec<usize> = Vec::new();
    let mut end = frame_step;
    while end < hashes.len() {
        frame_ends.push(end);
        end += frame_step;
    }
    if !hashes.is_empty() {
        frame_ends.push(hashes.len());
    }

    for (frame_index, end_count) in frame_ends.iter().copied().enumerate() {
        let frame_hash = hashes[end_count.saturating_sub(1)];
        let timestamp_ms = consensus.headers_store.get_timestamp(frame_hash).unwrap_or_default();
        let timestamp = timestamp_ms as f64 / 1000.0;
        let finalized_cutoff = end_count.saturating_sub(finality_depth);

        let mut current_order_rank: usize = 0;

        for (block_index, hash) in hashes.iter().take(end_count).enumerate() {
            let txs = match consensus.block_transactions_store.get(*hash) {
                Ok(txs) => txs,
                Err(_) => continue,
            };

            let block_id = hash.to_string();
            let is_final = block_index + 1 <= finalized_cutoff;

            for tx in txs.iter() {
                let tx_id = tx.id().to_string();

                if let Err(e) = writeln!(
                    file,
                    "{},{},{},{},{},{},{}",
                    frame_index,
                    end_count,
                    timestamp,
                    tx_snapshot_csv_escape(&tx_id),
                    current_order_rank,
                    is_final,
                    tx_snapshot_csv_escape(&block_id),
                ) {
                    warn!("Failed writing tx-order snapshot row to {}: {}", output_path, e);
                    return;
                }

                current_order_rank += 1;
            }
        }
    }

    info!("Wrote tx-order snapshots CSV to {} with {} frames", output_path, frame_ends.len());
}

fn export_dag_visualization_json(consensus: &Consensus, genesis_hash: Hash, output_path: &str, include_genesis: bool) {
    use crate::dag_visualizer_classifier::{BlockRecord, ClassifierConfig, CreatorType, GhostdagColor, export_whole_dag_to_json};
    use std::collections::{HashMap as StdHashMap, HashSet as StdHashSet};

    if let Some(parent_dir) = std::path::Path::new(output_path).parent() {
        if let Err(e) = std::fs::create_dir_all(parent_dir) {
            warn!("Failed to create DAG visualization output directory {:?}: {}", parent_dir, e);
            return;
        }
    }

    let hashes = topologically_ordered_hashes(consensus, genesis_hash, include_genesis);

    let id_by_hash: StdHashMap<Hash, u64> = hashes.iter().enumerate().map(|(index, hash)| (*hash, index as u64 + 1)).collect();

    // First pass: infer block coloring from GHOSTDAG merge sets.
    let mut blue_hashes: StdHashSet<Hash> = StdHashSet::new();
    let mut red_hashes: StdHashSet<Hash> = StdHashSet::new();

    blue_hashes.insert(genesis_hash);

    for hash in &hashes {
        if let Ok(data) = consensus.ghostdag_store.get_data(*hash) {
            blue_hashes.insert(data.selected_parent);

            for blue in data.mergeset_blues.iter() {
                blue_hashes.insert(*blue);
            }

            for red in data.mergeset_reds.iter() {
                red_hashes.insert(*red);
            }
        }
    }

    let mut blocks: Vec<BlockRecord> = Vec::new();

    for hash in hashes {
        let header = match consensus.headers_store.get_header(hash) {
            Ok(header) => header,
            Err(e) => {
                warn!("Failed reading header for block {}: {}", hash, e);
                continue;
            }
        };

        let parents: Vec<u64> = header.direct_parents().iter().filter_map(|parent| id_by_hash.get(parent).copied()).collect();

        let timestamp_ms = consensus.headers_store.get_timestamp(hash).unwrap_or_default();

        let ghostdag_data = consensus.ghostdag_store.get_data(hash).ok();

        let selected_parent = ghostdag_data.as_ref().and_then(|data| id_by_hash.get(&data.selected_parent).copied());

        let blue_score = ghostdag_data.as_ref().map(|data| data.blue_score).unwrap_or_default();

        let merge_set_size =
            ghostdag_data.as_ref().map(|data| data.mergeset_blues.len() + data.mergeset_reds.len()).unwrap_or_default();

        // Temporary proxy:
        // true anticone size should be added later.
        // For now, red mergeset size gives us a useful conflict/degradation signal.
        let anticone_size = ghostdag_data.as_ref().map(|data| data.mergeset_reds.len()).unwrap_or_default();

        let color = if red_hashes.contains(&hash) {
            GhostdagColor::Red
        } else if blue_hashes.contains(&hash) || hash == genesis_hash {
            GhostdagColor::Blue
        } else {
            GhostdagColor::Unknown
        };

        let Some(block_id) = id_by_hash.get(&hash).copied() else {
            continue;
        };

        blocks.push(BlockRecord {
            block_id,
            timestamp: timestamp_ms as f64 / 1000.0,
            creator: CreatorType::Honest,

            parents,
            selected_parent,

            color,
            blue_score,

            anticone_size,
            merge_set_size,

            is_withheld: false,
            release_time: None,
            is_hourglass: false,

            x: None,
            y: None,
        });
    }

    let cfg = ClassifierConfig::default();

    if let Err(e) = export_whole_dag_to_json(&blocks, output_path, &cfg) {
        warn!("Failed writing DAG visualization JSON to {}: {}", output_path, e);
        return;
    }

    info!("Wrote DAG visualization JSON to {} with {} blocks", output_path, blocks.len());
}
//ends here
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pruning_via_simpa() {
        let mut args = Args::parse_from(std::iter::empty::<&str>());
        args.bps = 1.0;
        args.target_blocks = Some(5000);
        args.tpb = 1;
        args.test_pruning = true;

        kaspa_core::log::try_init_logger(&args.log_level);
        // As we log the panic, we want to set it up after the logger
        kaspa_core::panic::configure_panic();
        main_impl(args);
    }
    #[test]
    fn test_dag_visualizer_export_via_simpa() {
        let mut args = Args::parse_from(std::iter::empty::<&str>());
        args.bps = 1.0;
        args.target_blocks = Some(1000);
        args.tpb = 1;

        // Important: no pruning for the visualizer export test.
        args.test_pruning = false;

        args.dag_topology_output = Some("dag_topology_real.csv".to_string());
        args.dag_topology_include_genesis = true;

        kaspa_core::log::try_init_logger(&args.log_level);
        kaspa_core::panic::configure_panic();
        main_impl(args);
    }
}
