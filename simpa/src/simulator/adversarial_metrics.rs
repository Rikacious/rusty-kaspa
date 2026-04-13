use kaspa_hashes::Hash;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone)]
pub enum AttackEventKind {
    PrivateTipExtended,
    WithheldBlockCreated,
    WithheldBlockReleased,
    BurstReleased { released_count: usize },
}

impl AttackEventKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            AttackEventKind::PrivateTipExtended => "PrivateTipExtended",
            AttackEventKind::WithheldBlockCreated => "WithheldBlockCreated",
            AttackEventKind::WithheldBlockReleased => "WithheldBlockReleased",
            AttackEventKind::BurstReleased { .. } => "BurstReleased",
        }
    }

    pub fn released_count(&self) -> usize {
        match self {
            AttackEventKind::BurstReleased { released_count } => *released_count,
            _ => 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AttackEvent {
    pub miner_id: u64,
    pub is_adversarial: bool,
    pub sim_time_ms: u64,
    pub block_hash: Hash,
    pub blue_score: u64,
    pub selected_parent: Option<Hash>,
    pub kind: AttackEventKind,
}

#[derive(Debug, Clone)]
pub struct AdvantageSample {
    pub sim_time_ms: u64,
    pub block_hash: Hash,
    pub honest_blue_score: u64,
    pub attacker_blue_score: u64,
    pub advantage: i64,
}

#[derive(Debug, Default, Clone)]
pub struct AdversarialMetrics {
    pub events: Vec<AttackEvent>,
    pub advantage_samples: Vec<AdvantageSample>,
}

pub type SharedAdversarialMetrics = Arc<Mutex<AdversarialMetrics>>;

impl AdversarialMetrics {
    pub fn record_event(&mut self, event: AttackEvent) {
        self.events.push(event);
    }

    pub fn record_advantage(&mut self, sample: AdvantageSample) {
        self.advantage_samples.push(sample);
    }
}

pub fn new_shared_metrics() -> SharedAdversarialMetrics {
    Arc::new(Mutex::new(AdversarialMetrics::default()))
}
