use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

/// GHOSTDAG / DAG health visualization primitives.
/// This module is intentionally independent from rendering.
/// It produces JSON frames that a frontend can render with D3, egui, Bevy, etc.

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum CreatorType {
    Honest,
    Adversarial,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum GhostdagColor {
    Blue,
    Red,
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum HealthRegion {
    Stable,
    Degraded,
    Collapse,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockRecord {
    pub block_id: u64,
    pub timestamp: f64,
    pub creator: CreatorType,
    pub parents: Vec<u64>,

    /// GHOSTDAG selected parent. This should usually be one of `parents`.
    pub selected_parent: Option<u64>,

    /// GHOSTDAG output.
    pub color: GhostdagColor,
    pub blue_score: u64,

    /// Topology / security diagnostics.
    pub anticone_size: usize,
    pub merge_set_size: usize,
    pub is_withheld: bool,
    pub release_time: Option<f64>,
    pub is_hourglass: bool,

    /// Optional layout fields. These can be filled by the backend or frontend.
    pub x: Option<f64>,
    pub y: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagEdge {
    pub from_parent: u64,
    pub to_child: u64,
    pub selected_parent_edge: bool,
    pub withheld_edge: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowMetrics {
    pub start_time: f64,
    pub end_time: f64,

    pub total_blocks: usize,
    pub blue_blocks: usize,
    pub red_blocks: usize,
    pub withheld_blocks: usize,
    pub hourglass_blocks: usize,

    pub blue_ratio: f64,
    pub red_ratio: f64,
    pub dag_width: usize,
    pub avg_anticone_size: f64,
    pub max_anticone_size: usize,

    /// adversarial_score - honest_score, or any advantage process value from your simulator.
    pub advantage: f64,

    /// Number of consecutive windows with positive advantage up to this window.
    pub positive_advantage_streak: usize,

    /// Optional simulator metric. Higher is better.
    pub confirmation_margin: Option<f64>,

    /// Count of hourglass disruptions in this time window.
    pub hourglass_disruption_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegionClassification {
    pub region: HealthRegion,
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VisualizationFrame {
    pub start_time: f64,
    pub end_time: f64,
    pub blocks: Vec<BlockRecord>,
    pub edges: Vec<DagEdge>,
    pub metrics: WindowMetrics,
    pub classification: RegionClassification,
}

#[derive(Debug, Clone)]
pub struct ClassifierConfig {
    /// GHOSTDAG k parameter.
    pub k: usize,

    /// Stable if blue ratio is at least this value.
    pub stable_blue_ratio_min: f64,

    /// Collapse if blue ratio falls below this value.
    pub collapse_blue_ratio_max: f64,

    /// Collapse if red ratio exceeds this value.
    pub collapse_red_ratio_min: f64,

    /// Degraded if positive advantage persists this many windows.
    pub degraded_positive_advantage_streak: usize,

    /// Collapse if positive advantage persists this many windows.
    pub collapse_positive_advantage_streak: usize,

    /// Collapse if avg anticone exceeds k * this multiplier.
    pub collapse_anticone_multiplier: f64,

    /// Degraded if DAG width exceeds this value. Tune per BPS/delay.
    pub degraded_dag_width_min: usize,

    /// Collapse if DAG width exceeds this value. Tune per BPS/delay.
    pub collapse_dag_width_min: usize,

    /// Optional: collapse if confirmation margin drops below this value.
    pub min_confirmation_margin: Option<f64>,
}

impl Default for ClassifierConfig {
    fn default() -> Self {
        Self {
            k: 20,
            stable_blue_ratio_min: 0.85,
            collapse_blue_ratio_max: 0.60,
            collapse_red_ratio_min: 0.40,
            degraded_positive_advantage_streak: 3,
            collapse_positive_advantage_streak: 8,
            collapse_anticone_multiplier: 2.0,
            degraded_dag_width_min: 30,
            collapse_dag_width_min: 80,
            min_confirmation_margin: None,
        }
    }
}

pub fn classify_region(metrics: &WindowMetrics, cfg: &ClassifierConfig) -> RegionClassification {
    let mut reasons = Vec::new();
    let k = cfg.k as f64;

    let collapse_by_blue = metrics.blue_ratio < cfg.collapse_blue_ratio_max;
    let collapse_by_red = metrics.red_ratio > cfg.collapse_red_ratio_min;
    let collapse_by_adv = metrics.positive_advantage_streak >= cfg.collapse_positive_advantage_streak;
    let collapse_by_anticone = metrics.avg_anticone_size > k * cfg.collapse_anticone_multiplier;
    let collapse_by_width = metrics.dag_width >= cfg.collapse_dag_width_min;
    let collapse_by_margin =
        cfg.min_confirmation_margin.zip(metrics.confirmation_margin).map(|(min_margin, margin)| margin < min_margin).unwrap_or(false);

    if collapse_by_blue {
        reasons.push(format!("blue_ratio {:.3} fell below collapse threshold {:.3}", metrics.blue_ratio, cfg.collapse_blue_ratio_max));
    }
    if collapse_by_red {
        reasons.push(format!("red_ratio {:.3} exceeded collapse threshold {:.3}", metrics.red_ratio, cfg.collapse_red_ratio_min));
    }
    if collapse_by_adv {
        reasons.push(format!("positive advantage persisted for {} windows", metrics.positive_advantage_streak));
    }
    if collapse_by_anticone {
        reasons.push(format!(
            "avg_anticone_size {:.2} exceeded {:.2} = k * multiplier",
            metrics.avg_anticone_size,
            k * cfg.collapse_anticone_multiplier
        ));
    }
    if collapse_by_width {
        reasons.push(format!("dag_width {} exceeded collapse threshold {}", metrics.dag_width, cfg.collapse_dag_width_min));
    }
    if collapse_by_margin {
        reasons.push("confirmation_margin fell below safety threshold".to_string());
    }

    if !reasons.is_empty() {
        return RegionClassification { region: HealthRegion::Collapse, reasons };
    }

    let degraded_by_blue = metrics.blue_ratio < cfg.stable_blue_ratio_min;
    let degraded_by_red = metrics.red_ratio > 1.0 - cfg.stable_blue_ratio_min;
    let degraded_by_adv = metrics.positive_advantage_streak >= cfg.degraded_positive_advantage_streak;
    let degraded_by_anticone = metrics.avg_anticone_size > k;
    let degraded_by_width = metrics.dag_width >= cfg.degraded_dag_width_min;
    let degraded_by_hourglass = metrics.hourglass_disruption_count > 0;

    if degraded_by_blue {
        reasons.push(format!("blue_ratio {:.3} below stable threshold {:.3}", metrics.blue_ratio, cfg.stable_blue_ratio_min));
    }
    if degraded_by_red {
        reasons.push(format!("red_ratio {:.3} above stable tolerance {:.3}", metrics.red_ratio, 1.0 - cfg.stable_blue_ratio_min));
    }
    if degraded_by_adv {
        reasons.push(format!("positive advantage streak reached {} windows", metrics.positive_advantage_streak));
    }
    if degraded_by_anticone {
        reasons.push(format!("avg_anticone_size {:.2} exceeded k={}", metrics.avg_anticone_size, cfg.k));
    }
    if degraded_by_width {
        reasons.push(format!("dag_width {} exceeded degraded threshold {}", metrics.dag_width, cfg.degraded_dag_width_min));
    }
    if degraded_by_hourglass {
        reasons.push(format!("hourglass_disruption_count = {}", metrics.hourglass_disruption_count));
    }

    if !reasons.is_empty() {
        RegionClassification { region: HealthRegion::Degraded, reasons }
    } else {
        RegionClassification {
            region: HealthRegion::Stable,
            reasons: vec!["blue ratio, anticone size, DAG width, and advantage are within stable bounds".to_string()],
        }
    }
}

pub fn build_edges(blocks: &[BlockRecord]) -> Vec<DagEdge> {
    let mut edges = Vec::new();

    for block in blocks {
        for parent in &block.parents {
            edges.push(DagEdge {
                from_parent: *parent,
                to_child: block.block_id,
                selected_parent_edge: Some(*parent) == block.selected_parent,
                withheld_edge: block.is_withheld,
            });
        }
    }

    edges
}

/// Approximate visual DAG width in a window.
/// Here width is the max number of blocks in a coarse timestamp bucket.
/// For a stricter topology width, replace this with antichain-width estimation.
pub fn estimate_dag_width(blocks: &[BlockRecord], bucket_seconds: f64) -> usize {
    if blocks.is_empty() {
        return 0;
    }

    let min_t = blocks.iter().map(|b| b.timestamp).fold(f64::INFINITY, f64::min);

    let mut buckets: HashMap<i64, usize> = HashMap::new();
    for b in blocks {
        let bucket = ((b.timestamp - min_t) / bucket_seconds.max(1e-9)).floor() as i64;
        *buckets.entry(bucket).or_insert(0) += 1;
    }

    buckets.values().copied().max().unwrap_or(0)
}

/// Assigns simple deterministic layout coordinates.
/// x = timestamp.
/// y = lane chosen to reduce direct parent-child overlap.
pub fn assign_layout(blocks: &mut [BlockRecord]) {
    blocks.sort_by(|a, b| a.timestamp.partial_cmp(&b.timestamp).unwrap());

    let mut lane_by_block: HashMap<u64, usize> = HashMap::new();
    let mut next_lane = 0usize;

    for block in blocks.iter_mut() {
        let preferred_lane = block
            .selected_parent
            .and_then(|p| lane_by_block.get(&p).copied())
            .or_else(|| block.parents.iter().find_map(|p| lane_by_block.get(p).copied()));

        let lane = match preferred_lane {
            Some(parent_lane) => {
                // Move adversarial/withheld blocks slightly away from selected-chain lane.
                if block.is_withheld || block.creator == CreatorType::Adversarial { parent_lane + 1 } else { parent_lane }
            }
            None => {
                let lane = next_lane;
                next_lane += 1;
                lane
            }
        };

        block.x = Some(block.timestamp);
        block.y = Some(lane as f64);
        lane_by_block.insert(block.block_id, lane);
    }
}

pub fn compute_window_metrics(
    blocks: &[BlockRecord],
    start_time: f64,
    end_time: f64,
    advantage: f64,
    positive_advantage_streak: usize,
    confirmation_margin: Option<f64>,
    hourglass_disruption_count: usize,
) -> WindowMetrics {
    let total_blocks = blocks.len();
    let blue_blocks = blocks.iter().filter(|b| b.color == GhostdagColor::Blue).count();
    let red_blocks = blocks.iter().filter(|b| b.color == GhostdagColor::Red).count();
    let withheld_blocks = blocks.iter().filter(|b| b.is_withheld).count();
    let hourglass_blocks = blocks.iter().filter(|b| b.is_hourglass).count();

    let blue_ratio = if total_blocks > 0 { blue_blocks as f64 / total_blocks as f64 } else { 1.0 };
    let red_ratio = if total_blocks > 0 { red_blocks as f64 / total_blocks as f64 } else { 0.0 };

    let anticone_sum: usize = blocks.iter().map(|b| b.anticone_size).sum();
    let avg_anticone_size = if total_blocks > 0 { anticone_sum as f64 / total_blocks as f64 } else { 0.0 };
    let max_anticone_size = blocks.iter().map(|b| b.anticone_size).max().unwrap_or(0);

    WindowMetrics {
        start_time,
        end_time,
        total_blocks,
        blue_blocks,
        red_blocks,
        withheld_blocks,
        hourglass_blocks,
        blue_ratio,
        red_ratio,
        dag_width: estimate_dag_width(blocks, 1.0),
        avg_anticone_size,
        max_anticone_size,
        advantage,
        positive_advantage_streak,
        confirmation_margin,
        hourglass_disruption_count,
    }
}

pub fn build_visualization_frame(
    mut blocks: Vec<BlockRecord>,
    start_time: f64,
    end_time: f64,
    advantage: f64,
    positive_advantage_streak: usize,
    confirmation_margin: Option<f64>,
    hourglass_disruption_count: usize,
    cfg: &ClassifierConfig,
) -> VisualizationFrame {
    assign_layout(&mut blocks);
    let edges = build_edges(&blocks);
    let metrics = compute_window_metrics(
        &blocks,
        start_time,
        end_time,
        advantage,
        positive_advantage_streak,
        confirmation_margin,
        hourglass_disruption_count,
    );
    let classification = classify_region(&metrics, cfg);

    VisualizationFrame { start_time, end_time, blocks, edges, metrics, classification }
}

/// Utility for sliding-window frame generation.
pub fn build_frames(all_blocks: &[BlockRecord], window_seconds: f64, cfg: &ClassifierConfig) -> Vec<VisualizationFrame> {
    if all_blocks.is_empty() {
        return Vec::new();
    }

    let min_t = all_blocks.iter().map(|b| b.timestamp).fold(f64::INFINITY, f64::min);
    let max_t = all_blocks.iter().map(|b| b.timestamp).fold(f64::NEG_INFINITY, f64::max);

    let mut frames = Vec::new();
    let mut t = min_t;
    let mut positive_advantage_streak = 0usize;

    while t <= max_t {
        let start = t;
        let end = t + window_seconds;
        let window_blocks: Vec<BlockRecord> =
            all_blocks.iter().filter(|b| b.timestamp >= start && b.timestamp < end).cloned().collect();

        // Placeholder advantage: replace with simulator-provided adv(t).
        let honest_blue =
            window_blocks.iter().filter(|b| b.creator == CreatorType::Honest && b.color == GhostdagColor::Blue).count() as f64;
        let adversarial_blue =
            window_blocks.iter().filter(|b| b.creator == CreatorType::Adversarial && b.color == GhostdagColor::Blue).count() as f64;
        let advantage = adversarial_blue - honest_blue;

        if advantage > 0.0 {
            positive_advantage_streak += 1;
        } else {
            positive_advantage_streak = 0;
        }

        let hourglass_disruption_count = window_blocks.iter().filter(|b| b.is_hourglass && b.color == GhostdagColor::Red).count();

        frames.push(build_visualization_frame(
            window_blocks,
            start,
            end,
            advantage,
            positive_advantage_streak,
            None,
            hourglass_disruption_count,
            cfg,
        ));

        t = end;
    }

    frames
}

pub fn export_frames_to_json<P: AsRef<std::path::Path>>(
    all_blocks: &[BlockRecord],
    output_path: P,
    window_seconds: f64,
    cfg: &ClassifierConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let frames = build_frames(all_blocks, window_seconds, cfg);
    let json = serde_json::to_string_pretty(&frames)?;
    std::fs::write(output_path, json)?;
    Ok(())
}

pub fn export_whole_dag_to_json<P: AsRef<std::path::Path>>(
    all_blocks: &[BlockRecord],
    output_path: P,
    cfg: &ClassifierConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    if all_blocks.is_empty() {
        let json = serde_json::to_string_pretty(&Vec::<VisualizationFrame>::new())?;
        std::fs::write(output_path, json)?;
        return Ok(());
    }

    let start_time = all_blocks.iter().map(|b| b.timestamp).fold(f64::INFINITY, f64::min);

    let end_time = all_blocks.iter().map(|b| b.timestamp).fold(f64::NEG_INFINITY, f64::max);

    let hourglass_disruption_count = all_blocks.iter().filter(|b| b.is_hourglass && b.color == GhostdagColor::Red).count();

    let frame = build_visualization_frame(
        all_blocks.to_vec(),
        start_time,
        end_time,
        0.0, // placeholder whole-run advantage
        0,   // placeholder positive advantage streak
        None,
        hourglass_disruption_count,
        cfg,
    );

    let frames = vec![frame];
    let json = serde_json::to_string_pretty(&frames)?;
    std::fs::write(output_path, json)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_stable_window() {
        let cfg = ClassifierConfig::default();
        let metrics = WindowMetrics {
            start_time: 0.0,
            end_time: 10.0,
            total_blocks: 100,
            blue_blocks: 92,
            red_blocks: 8,
            withheld_blocks: 0,
            hourglass_blocks: 0,
            blue_ratio: 0.92,
            red_ratio: 0.08,
            dag_width: 10,
            avg_anticone_size: 8.0,
            max_anticone_size: 14,
            advantage: -10.0,
            positive_advantage_streak: 0,
            confirmation_margin: Some(10.0),
            hourglass_disruption_count: 0,
        };

        let result = classify_region(&metrics, &cfg);
        assert_eq!(result.region, HealthRegion::Stable);
    }

    #[test]
    fn classifies_degraded_window() {
        let cfg = ClassifierConfig::default();
        let metrics = WindowMetrics {
            start_time: 0.0,
            end_time: 10.0,
            total_blocks: 100,
            blue_blocks: 75,
            red_blocks: 25,
            withheld_blocks: 0,
            hourglass_blocks: 0,
            blue_ratio: 0.75,
            red_ratio: 0.25,
            dag_width: 35,
            avg_anticone_size: 25.0,
            max_anticone_size: 40,
            advantage: 2.0,
            positive_advantage_streak: 3,
            confirmation_margin: Some(4.0),
            hourglass_disruption_count: 1,
        };

        let result = classify_region(&metrics, &cfg);
        assert_eq!(result.region, HealthRegion::Degraded);
    }

    #[test]
    fn classifies_collapse_window() {
        let cfg = ClassifierConfig::default();
        let metrics = WindowMetrics {
            start_time: 0.0,
            end_time: 10.0,
            total_blocks: 100,
            blue_blocks: 55,
            red_blocks: 45,
            withheld_blocks: 10,
            hourglass_blocks: 2,
            blue_ratio: 0.55,
            red_ratio: 0.45,
            dag_width: 90,
            avg_anticone_size: 50.0,
            max_anticone_size: 80,
            advantage: 10.0,
            positive_advantage_streak: 9,
            confirmation_margin: Some(0.5),
            hourglass_disruption_count: 2,
        };

        let result = classify_region(&metrics, &cfg);
        assert_eq!(result.region, HealthRegion::Collapse);
    }
    #[test]
    fn exports_dummy_dag_json() {
        let blocks = vec![
            BlockRecord {
                block_id: 1,
                timestamp: 0.0,
                creator: CreatorType::Honest,
                parents: vec![],
                selected_parent: None,
                color: GhostdagColor::Blue,
                blue_score: 1,
                anticone_size: 0,
                merge_set_size: 0,
                is_withheld: false,
                release_time: None,
                is_hourglass: false,
                x: None,
                y: None,
            },
            BlockRecord {
                block_id: 2,
                timestamp: 1.0,
                creator: CreatorType::Honest,
                parents: vec![1],
                selected_parent: Some(1),
                color: GhostdagColor::Blue,
                blue_score: 2,
                anticone_size: 1,
                merge_set_size: 1,
                is_withheld: false,
                release_time: None,
                is_hourglass: false,
                x: None,
                y: None,
            },
            BlockRecord {
                block_id: 3,
                timestamp: 1.2,
                creator: CreatorType::Adversarial,
                parents: vec![1],
                selected_parent: Some(1),
                color: GhostdagColor::Red,
                blue_score: 1,
                anticone_size: 25,
                merge_set_size: 1,
                is_withheld: false,
                release_time: None,
                is_hourglass: false,
                x: None,
                y: None,
            },
        ];

        let cfg = ClassifierConfig::default();

        export_frames_to_json(&blocks, "dag_frames_dummy.json", 10.0, &cfg).expect("failed to export dummy DAG frames");
    }
}
