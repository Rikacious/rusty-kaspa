use crate::simulator::adversarial_metrics::{AdvantageSample, AttackEvent, AttackEventKind, SharedAdversarialMetrics};
use crate::simulator::dag_export::append_mined_block_row;
use indexmap::IndexSet;
use itertools::Itertools;
use kaspa_consensus::consensus::Consensus;
use kaspa_consensus::model::stores::ghostdag::GhostdagStoreReader;
use kaspa_consensus::model::stores::virtual_state::VirtualStateStoreReader;
use kaspa_consensus::params::Params;
use kaspa_consensus_core::api::ConsensusApi;
use kaspa_consensus_core::block::{Block, TemplateBuildMode, TemplateTransactionSelector};
use kaspa_consensus_core::coinbase::MinerData;
use kaspa_consensus_core::mass::MassCalculator;
use kaspa_consensus_core::sign::sign;
use kaspa_consensus_core::subnets::SUBNETWORK_ID_NATIVE;
use kaspa_consensus_core::tx::{
    MutableTransaction, ScriptPublicKey, ScriptVec, Transaction, TransactionInput, TransactionOutpoint, TransactionOutput, UtxoEntry,
};
use kaspa_consensus_core::utxo::utxo_view::UtxoView;
use kaspa_core::trace;
use kaspa_hashes::Hash;
use kaspa_utils::sim::{Environment, Process, Resumption, Suspension};
use rand::Rng;
use rand::rngs::ThreadRng;
use rand_distr::{Distribution, Exp};
use rayon::prelude::{IntoParallelIterator, ParallelIterator};
use std::cmp::max;
use std::iter::once;
use std::sync::Arc;

struct OnetimeTxSelector {
    txs: Option<Vec<Transaction>>,
}

impl OnetimeTxSelector {
    fn new(txs: Vec<Transaction>) -> Self {
        Self { txs: Some(txs) }
    }
}

impl TemplateTransactionSelector for OnetimeTxSelector {
    fn select_transactions(&mut self) -> Vec<Transaction> {
        self.txs.take().unwrap()
    }

    fn reject_selection(&mut self, _tx_id: kaspa_consensus_core::tx::TransactionId) {
        unimplemented!()
    }

    fn is_successful(&self) -> bool {
        true
    }
}

pub struct Miner {
    // ID
    pub(super) id: u64,

    // Consensus
    pub(super) consensus: Arc<Consensus>,
    pub(super) params: Params,

    // Miner data
    miner_data: MinerData,
    secret_key: secp256k1::SecretKey,

    // UTXO data related to this miner
    possible_unspent_outpoints: IndexSet<TransactionOutpoint>,

    // Rand
    dist: Exp<f64>, // The time interval between Poisson(lambda) events distributes ~Exp(lambda)
    rng: ThreadRng,

    // Counters
    num_blocks: u64,
    sim_time: u64,

    // Config
    target_txs_per_block: u64,
    target_blocks: Option<u64>,
    max_cached_outpoints: usize,
    long_payload: bool,

    // Mass calculator
    mass_calculator: MassCalculator,
    // Adversarial mining fields
    pub(super) is_adversarial: bool,
    pub(super) attack_strategy: AttackStrategy,
    pub(super) hash_power_fraction: f64,
    pub(super) withheld_blocks: Vec<Block>,
    pub(super) burst_release_counter: u64,
    pub(super) adversarial_metrics: SharedAdversarialMetrics,
    pub(super) private_attacker_tip: Option<Hash>,
    pub(super) private_attacker_tip_blue_score: u64,
    pub(super) public_attacker_tip: Option<Hash>,
    pub(super) public_attacker_tip_blue_score: u64,
}

#[derive(Debug, Clone)]
pub enum AttackStrategy {
    None,
    Withhold(f64),     // Withhold fraction of blocks
    BurstRelease(u64), // Release withheld blocks in bursts
} // end

impl Miner {
    pub fn new(
        id: u64,
        bps: f64,
        hashrate: f64,
        sk: secp256k1::SecretKey,
        pk: secp256k1::PublicKey,
        consensus: Arc<Consensus>,
        params: &Params,
        target_txs_per_block: u64,
        target_blocks: Option<u64>,
        long_payload: bool,
        is_adversarial: bool, //extended
        attack_strategy: AttackStrategy,
        hash_power_fraction: f64,
        adversarial_metrics: SharedAdversarialMetrics,
    ) -> Self {
        let (schnorr_public_key, _) = pk.x_only_public_key();
        let script_pub_key_script = once(0x20).chain(schnorr_public_key.serialize()).chain(once(0xac)).collect_vec(); // TODO: Use script builder when available to create p2pk properly
        let script_pub_key_script_vec = ScriptVec::from_slice(&script_pub_key_script);
        Self {
            id,
            consensus,
            params: params.clone(),
            miner_data: MinerData::new(ScriptPublicKey::new(0, ScriptVec::from_slice(&script_pub_key_script_vec)), Vec::new()),
            secret_key: sk,
            possible_unspent_outpoints: IndexSet::new(),
            dist: Exp::new(bps * hashrate).unwrap(),
            rng: rand::thread_rng(),
            num_blocks: 0,
            sim_time: 0,
            target_txs_per_block,
            target_blocks,
            max_cached_outpoints: 10_000,
            mass_calculator: MassCalculator::new(
                params.mass_per_tx_byte,
                params.mass_per_script_pub_key_byte,
                params.mass_per_sig_op,
                params.storage_mass_parameter,
            ),
            long_payload,
            is_adversarial,
            attack_strategy,
            hash_power_fraction,
            withheld_blocks: Vec::new(),
            burst_release_counter: 0,
            adversarial_metrics,
            private_attacker_tip: None,
            private_attacker_tip_blue_score: 0,
            public_attacker_tip: None,
            public_attacker_tip_blue_score: 0,
        }
    }

    fn build_new_block(&mut self, timestamp: u64) -> Block {
        let txs = self.build_txs();
        let nonce = self.id;
        let session = self.consensus.acquire_session();
        let mut block_template = self
            .consensus
            .build_block_template(self.miner_data.clone(), Box::new(OnetimeTxSelector::new(txs)), TemplateBuildMode::Standard)
            .expect("simulation txs are selected in sync with virtual state and are expected to be valid");
        drop(session);
        block_template.block.header.timestamp = timestamp; // Use simulation time rather than real time
        block_template.block.header.nonce = nonce;
        block_template.block.header.finalize();
        block_template.block.to_immutable()
    }
    fn block_blue_score(&self, hash: Hash) -> Option<u64> {
        self.consensus.ghostdag_store.get_data(hash).ok().map(|data| data.blue_score)
    }

    fn selected_parent_of(&self, block: &Block) -> Option<Hash> {
        block.header.direct_parents().iter().copied().next()
    }

    fn estimated_block_blue_score(&self, block: &Block) -> u64 {
        self.block_blue_score(block.hash())
            .or_else(|| self.selected_parent_of(block).and_then(|parent| self.block_blue_score(parent).map(|s| s + 1)))
            .unwrap_or(0)
    }

    fn best_withheld_tip_info(&self) -> Option<(Hash, u64)> {
        self.withheld_blocks.iter().map(|b| (b.hash(), self.estimated_block_blue_score(b))).max_by_key(|(_, score)| *score)
    }

    fn refresh_private_tip_from_withheld(&mut self) {
        if let Some((hash, score)) = self.best_withheld_tip_info() {
            self.private_attacker_tip = Some(hash);
            self.private_attacker_tip_blue_score = score;
        } else {
            self.private_attacker_tip = None;
            self.private_attacker_tip_blue_score = 0;
        }
    }

    fn update_public_tip_with(&mut self, block: &Block) {
        let score = self.estimated_block_blue_score(block);
        if score >= self.public_attacker_tip_blue_score {
            self.public_attacker_tip = Some(block.hash());
            self.public_attacker_tip_blue_score = score;
        }
    }

    fn current_honest_tip_blue_score(&self) -> u64 {
        self.consensus.get_virtual_parents().iter().next().copied().and_then(|tip| self.block_blue_score(tip)).unwrap_or(0)
    }
    fn record_attack_event(&self, env: &Environment<Block>, block: &Block, kind: AttackEventKind) {
        let blue_score = self.estimated_block_blue_score(block);
        let selected_parent = self.selected_parent_of(block);

        if let Ok(mut metrics) = self.adversarial_metrics.lock() {
            metrics.record_event(AttackEvent {
                miner_id: self.id,
                is_adversarial: self.is_adversarial,
                sim_time_ms: env.now(),
                block_hash: block.hash(),
                blue_score,
                selected_parent,
                kind,
            });
        }
    }
    fn record_advantage_sample(&self, env: &Environment<Block>, block: &Block) {
        if !self.is_adversarial {
            return;
        }

        let honest_blue_score = self.current_honest_tip_blue_score();
        let attacker_blue_score = self.private_attacker_tip_blue_score.max(self.public_attacker_tip_blue_score);

        let advantage = attacker_blue_score as i64 - honest_blue_score as i64;

        if let Ok(mut metrics) = self.adversarial_metrics.lock() {
            metrics.record_advantage(AdvantageSample {
                sim_time_ms: env.now(),
                block_hash: block.hash(),
                honest_blue_score,
                attacker_blue_score,
                advantage,
            });
        }
    }
    fn build_txs(&mut self) -> Vec<Transaction> {
        let virtual_read = self.consensus.virtual_stores.read();
        let virtual_state = virtual_read.state.get().unwrap();
        let virtual_utxo_view = &virtual_read.utxo_set;
        let multiple_outputs = self.possible_unspent_outpoints.len() < 5_000;
        let schnorr_key = secp256k1::Keypair::from_seckey_slice(secp256k1::SECP256K1, &self.secret_key.secret_bytes()).unwrap();
        let txs = self
            .possible_unspent_outpoints
            .iter()
            .filter_map(|&outpoint| {
                let entry = self.get_spendable_entry(virtual_utxo_view, outpoint, virtual_state.daa_score)?;
                let mut unsigned_tx = self.create_unsigned_tx(outpoint, entry.amount, multiple_outputs);
                if self.long_payload {
                    unsigned_tx.payload = vec![0; 90_000];
                }
                Some(MutableTransaction::with_entries(unsigned_tx, vec![entry]))
            })
            .take(self.target_txs_per_block as usize)
            .collect::<Vec<_>>()
            .into_par_iter()
            .map(|mutable_tx| {
                let signed_tx = sign(mutable_tx, schnorr_key);
                let mass = self.mass_calculator.calc_contextual_masses(&signed_tx.as_verifiable()).unwrap().storage_mass;
                signed_tx.tx.set_mass(mass);
                let mut signed_tx = signed_tx.tx;
                signed_tx.finalize();
                signed_tx
            })
            .collect::<Vec<_>>();

        for outpoint in txs.iter().flat_map(|t| t.inputs.iter().map(|i| i.previous_outpoint)) {
            self.possible_unspent_outpoints.swap_remove(&outpoint);
        }
        txs
    }

    fn get_spendable_entry(
        &self,
        utxo_view: &impl UtxoView,
        outpoint: TransactionOutpoint,
        virtual_daa_score: u64,
    ) -> Option<UtxoEntry> {
        let entry = utxo_view.get(&outpoint)?;
        if entry.amount < 2
            || (entry.is_coinbase
                && (virtual_daa_score as i64 - entry.block_daa_score as i64) <= self.params.coinbase_maturity() as i64)
        {
            return None;
        }
        Some(entry)
    }

    fn create_unsigned_tx(&self, outpoint: TransactionOutpoint, input_amount: u64, multiple_outputs: bool) -> Transaction {
        Transaction::new_non_finalized(
            0,
            vec![TransactionInput::new(outpoint, vec![], 0, 0)],
            if multiple_outputs && input_amount > 4 {
                vec![
                    TransactionOutput::new(input_amount / 2, self.miner_data.script_public_key.clone()),
                    TransactionOutput::new(input_amount / 2 - 1, self.miner_data.script_public_key.clone()),
                ]
            } else {
                vec![TransactionOutput::new(input_amount - 1, self.miner_data.script_public_key.clone())]
            },
            0,
            SUBNETWORK_ID_NATIVE,
            0,
            vec![],
        )
    }
    fn attack_name(&self) -> &'static str {
        match &self.attack_strategy {
            AttackStrategy::None => "none",
            AttackStrategy::Withhold(_) => "withhold",
            AttackStrategy::BurstRelease(_) => "burst",
        }
    }


    fn tx_csv_escape(value: &str) -> String {
        if value.contains(',') || value.contains('"') || value.contains('\n') || value.contains('\r') {
            format!("\"{}\"", value.replace('"', "\"\""))
        } else {
            value.to_string()
        }
    }

    fn tx_lifecycle_output_path(run_name: &str) -> String {
        if let Ok(path) = std::env::var("TX_LIFECYCLE_EXPORT_PATH") {
            return path;
        }

        if let Ok(dag_path) = std::env::var("DAG_EXPORT_PATH") {
            if let Some(parent) = std::path::Path::new(&dag_path).parent() {
                return format!("{}/{}_tx_lifecycle.csv", parent.display(), run_name);
            }
        }

        format!("dag_reconstruction/csv/{}_tx_lifecycle.csv", run_name)
    }

    fn append_tx_lifecycle_rows<T, M>(
        output_path: &str,
        run_name: &str,
        timestamp: T,
        miner_id: M,
        block_id: &str,
        block: &Block,
        is_adversarial_tx: bool,
        event_type: &str,
        is_released: bool,
    ) where
        T: std::fmt::Display,
        M: std::fmt::Display,
    {
        if block.transactions.is_empty() {
            return;
        }

        let path = std::path::Path::new(output_path);
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }

        let needs_header = !path.exists() || std::fs::metadata(path).map(|m| m.len() == 0).unwrap_or(true);
        let mut file = match std::fs::OpenOptions::new().create(true).append(true).open(path) {
            Ok(file) => file,
            Err(err) => {
                eprintln!("failed to open tx lifecycle export {}: {}", output_path, err);
                return;
            }
        };

        if needs_header {
            let header = "run_name,tx_id,is_adversarial_tx,creator_miner_id,created_time,first_seen_time,included_block_id,included_block_time,finalized_time,final_order_rank,event_type,is_released\n";
            let _ = std::io::Write::write_all(&mut file, header.as_bytes());
        }

        let timestamp_s = timestamp.to_string();
        let miner_id_s = miner_id.to_string();
        let first_seen_time = if is_released { timestamp_s.as_str() } else { "" };

        for tx in block.transactions.iter() {
            let tx_id_s = tx.id().to_string();
            let line = format!(
                "{},{},{},{},{},{},{},{},{},{},{},{}\n",
                Self::tx_csv_escape(run_name),
                Self::tx_csv_escape(&tx_id_s),
                is_adversarial_tx,
                Self::tx_csv_escape(&miner_id_s),
                Self::tx_csv_escape(&timestamp_s),
                Self::tx_csv_escape(first_seen_time),
                Self::tx_csv_escape(block_id),
                Self::tx_csv_escape(&timestamp_s),
                "",
                "",
                Self::tx_csv_escape(event_type),
                is_released,
            );
            let _ = std::io::Write::write_all(&mut file, line.as_bytes());
        }
    }

    fn export_mined_block(&self, env: &Environment<Block>, block: &Block, event_type: &str, is_released: bool) {
        let run_name = std::env::var("DAG_EXPORT_RUN").unwrap_or_else(|_| "dag_reconstruction_run".to_string());

        let output_path =
            std::env::var("DAG_EXPORT_PATH").unwrap_or_else(|_| format!("dag_reconstruction/csv/{}_mined_blocks.csv", run_name));

        let parent_ids: Vec<String> = block.header.direct_parents().iter().map(|parent| parent.to_string()).collect();

        append_mined_block_row(
            &output_path,
            &run_name,
            env.now(),
            self.id,
            &block.hash().to_string(),
            &parent_ids,
            self.is_adversarial,
            self.attack_name(),
            event_type,
            is_released,
        );

        let tx_output_path = Self::tx_lifecycle_output_path(&run_name);
        Self::append_tx_lifecycle_rows(
            &tx_output_path,
            &run_name,
            env.now(),
            self.id,
            &block.hash().to_string(),
            block,
            self.is_adversarial,
            event_type,
            is_released,
        );
    }
    pub fn mine(&mut self, env: &mut Environment<Block>) -> Suspension {
        let block = self.build_new_block(env.now());

        if self.is_adversarial {
            match self.attack_strategy.clone() {
                AttackStrategy::Withhold(withhold_prob) => {
                    if self.rng.r#gen::<f64>() < withhold_prob {
                        self.export_mined_block(env, &block, "withheld_block_created", false);

                        self.withheld_blocks.push(block.clone());
                        self.refresh_private_tip_from_withheld();
                        self.record_attack_event(env, &block, AttackEventKind::WithheldBlockCreated);
                        self.record_advantage_sample(env, &block);
                    } else {
                        self.export_mined_block(env, &block, "adversarial_block_published", true);

                        self.update_public_tip_with(&block);
                        self.record_attack_event(env, &block, AttackEventKind::WithheldBlockReleased);
                        env.broadcast(self.id, block.clone());
                        self.record_advantage_sample(env, &block);
                    }
                }

                AttackStrategy::BurstRelease(burst_size) => {
                    self.export_mined_block(env, &block, "withheld_block_created", false);

                    self.withheld_blocks.push(block.clone());
                    self.refresh_private_tip_from_withheld();
                    self.burst_release_counter += 1;
                    self.record_attack_event(env, &block, AttackEventKind::WithheldBlockCreated);
                    self.record_advantage_sample(env, &block);

                    if self.burst_release_counter >= burst_size {
                        let released_blocks: Vec<Block> = self.withheld_blocks.drain(..).collect();
                        let released_count = released_blocks.len();

                        self.private_attacker_tip = None;
                        self.private_attacker_tip_blue_score = 0;

                        for withheld_block in released_blocks {
                            self.update_public_tip_with(&withheld_block);
                            self.record_attack_event(env, &withheld_block, AttackEventKind::BurstReleased { released_count });
                            env.broadcast(self.id, withheld_block.clone());
                            self.record_advantage_sample(env, &withheld_block);
                        }

                        self.burst_release_counter = 0;
                    }
                }

                AttackStrategy::None => {
                    self.export_mined_block(env, &block, "adversarial_block_published", true);

                    self.update_public_tip_with(&block);
                    self.record_attack_event(env, &block, AttackEventKind::PrivateTipExtended);
                    env.broadcast(self.id, block.clone());
                    self.record_advantage_sample(env, &block);
                }
            }
        } else {
            self.export_mined_block(env, &block, "honest_block_published", true);
            env.broadcast(self.id, block.clone());
        }

        self.sample_mining_interval()
    }

    fn sample_mining_interval(&mut self) -> Suspension {
        Suspension::Timeout(max((self.dist.sample(&mut self.rng) * 1000.0) as u64, 1))
    }

    fn process_block(&mut self, block: Block, env: &mut Environment<Block>) -> Suspension {
        for tx in block.transactions.iter() {
            for (i, output) in tx.outputs.iter().enumerate() {
                if output.script_public_key.eq(&self.miner_data.script_public_key) {
                    if self.possible_unspent_outpoints.len() == self.max_cached_outpoints {
                        self.possible_unspent_outpoints.swap_remove_index(self.rng.gen_range(0..self.max_cached_outpoints));
                    }
                    self.possible_unspent_outpoints.insert(TransactionOutpoint::new(tx.id(), i as u32));
                }
            }
        }
        if self.report_progress(env) {
            Suspension::Halt
        } else {
            let session = self.consensus.acquire_session();
            let status = futures::executor::block_on(self.consensus.validate_and_insert_block(block).virtual_state_task).unwrap();
            assert!(status.is_utxo_valid_or_pending());
            drop(session);
            Suspension::Idle
        }
    }

    fn report_progress(&mut self, env: &mut Environment<Block>) -> bool {
        self.num_blocks += 1;
        if let Some(target_blocks) = self.target_blocks
            && self.num_blocks > target_blocks
        {
            return true; // Exit
        }
        if self.id != 0 {
            return false;
        }
        if self.num_blocks.is_multiple_of(50) || self.sim_time / 5000 != env.now() / 5000 {
            trace!("Simulation time: {}\tGenerated {} blocks", env.now() as f64 / 1000.0, self.num_blocks);
        }
        self.sim_time = env.now();
        false
    }
}

impl Process<Block> for Miner {
    fn resume(&mut self, resumption: Resumption<Block>, env: &mut Environment<Block>) -> Suspension {
        match resumption {
            Resumption::Initial => self.sample_mining_interval(),
            Resumption::Scheduled => self.mine(env),
            Resumption::Message(block) => self.process_block(block, env),
        }
    }
}
