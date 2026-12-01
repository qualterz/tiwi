use std::collections::{BTreeMap, HashMap};

use super::scenario::{
    ALL_CHURNS, ALL_FAULTS, Bitrate, Churn, Fault, LinkMedium, Load, QueueMode, ScenarioSpec,
    TransitTier, Uplink, ViewerMix,
};

/// A scenario produced by a suite or managed combinatorial explosion, with optional label/tier.
#[derive(Debug, Clone)]
pub struct SuiteEntry {
    pub tag: Option<String>,
    pub tier: &'static str,
    pub spec: ScenarioSpec,
}

/// Output of a managed combinatorial explosion, including exact pruning and dedup telemetry.
#[derive(Debug, Clone)]
pub struct ExplosionResult {
    pub entries: Vec<SuiteEntry>,
    pub raw_candidates: usize,
    pub pruned_by_reason: BTreeMap<&'static str, usize>,
    pub deduped: usize,
}

impl ExplosionResult {
    pub fn pruned_total(&self) -> usize {
        self.pruned_by_reason.values().sum()
    }
}

/// The 7-axis slices defining a combinatorial sweep space.
pub struct AxisGrid<'a> {
    pub uplinks: &'a [Uplink],
    pub bitrates: &'a [Bitrate],
    pub fps: &'a [u32],
    pub loads: &'a [Load],
    pub viewers: &'a [ViewerMix],
    pub churns: &'a [Churn],
    pub faults: &'a [Fault],
}

impl AxisGrid<'_> {
    pub fn sizes(&self) -> [usize; 7] {
        [
            self.uplinks.len(),
            self.bitrates.len(),
            self.fps.len(),
            self.loads.len(),
            self.viewers.len(),
            self.churns.len(),
            self.faults.len(),
        ]
    }

    pub fn total(&self) -> usize {
        self.sizes().into_iter().product()
    }

    fn for_each_indexed(&self, mut f: impl FnMut([u16; 7], ScenarioSpec)) {
        for (i0, &uplink) in self.uplinks.iter().enumerate() {
            for (i1, &bitrate) in self.bitrates.iter().enumerate() {
                for (i2, &fps) in self.fps.iter().enumerate() {
                    for (i3, &load) in self.loads.iter().enumerate() {
                        for (i4, &viewers) in self.viewers.iter().enumerate() {
                            for (i5, &churn) in self.churns.iter().enumerate() {
                                for (i6, &fault) in self.faults.iter().enumerate() {
                                    let idx = [
                                        i0 as u16, i1 as u16, i2 as u16, i3 as u16, i4 as u16,
                                        i5 as u16, i6 as u16,
                                    ];
                                    f(
                                        idx,
                                        ScenarioSpec {
                                            uplink,
                                            bitrate,
                                            fps,
                                            load,
                                            viewers,
                                            churn,
                                            fault,
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// Unpruned Cartesian product of the axis slices.
    pub fn explode_all(&self, tier: &'static str) -> ExplosionResult {
        let total = self.total();
        let mut entries = Vec::with_capacity(total);
        self.for_each_indexed(|_, spec| {
            entries.push(SuiteEntry {
                tag: None,
                tier,
                spec,
            });
        });
        ExplosionResult {
            entries,
            raw_candidates: total,
            pruned_by_reason: BTreeMap::new(),
            deduped: 0,
        }
    }

    /// Explodes the Cartesian product, prunes unrealistic points via `validate_realism`, and
    /// deduplicates identical resolved scenarios (keeping the most accurately labeled load).
    pub fn explode_realistic(&self, tier: &'static str, max_viewers: usize) -> ExplosionResult {
        let mut result = ExplosionResult {
            entries: Vec::new(),
            raw_candidates: 0,
            pruned_by_reason: BTreeMap::new(),
            deduped: 0,
        };
        let mut seen: HashMap<DedupKey, usize> = HashMap::new();

        self.for_each_indexed(|_, spec| {
            result.raw_candidates += 1;
            if let Err(reason) = validate_realism(&spec, max_viewers) {
                *result.pruned_by_reason.entry(reason).or_insert(0) += 1;
                return;
            }
            insert_deduped(
                &mut result.entries,
                &mut seen,
                &mut result.deduped,
                SuiteEntry {
                    tag: None,
                    tier,
                    spec,
                },
                max_viewers,
            );
        });

        result
    }

    /// Deterministic, feasibility-constrained 2-way (pairwise) covering array over the 7 axes.
    /// Guarantees 100% coverage of every feasible pair `(axis_i = a, axis_j = b)` while emitting
    /// zero unrealistic combinations.
    pub fn constrained_pairwise(&self, max_viewers: usize, seed: u64) -> ExplosionResult {
        let sizes = self.sizes();
        let mut out = ExplosionResult {
            entries: Vec::new(),
            raw_candidates: 0,
            pruned_by_reason: BTreeMap::new(),
            deduped: 0,
        };
        if sizes.contains(&0) {
            return out;
        }

        let mut valid: Vec<[u16; 7]> = Vec::new();
        self.for_each_indexed(|idx, spec| {
            out.raw_candidates += 1;
            match validate_realism(&spec, max_viewers) {
                Ok(()) => valid.push(idx),
                Err(reason) => {
                    *out.pruned_by_reason.entry(reason).or_insert(0) += 1;
                }
            }
        });

        if valid.is_empty() {
            return out;
        }

        let chosen_tuples = if sizes.iter().filter(|&&s| s > 1).count() <= 1 {
            valid
        } else {
            cover_valid_pairs(&sizes, &valid, seed)
        };

        for t in chosen_tuples {
            out.entries.push(SuiteEntry {
                tag: None,
                tier: "pairwise",
                spec: ScenarioSpec {
                    uplink: self.uplinks[t[0] as usize],
                    bitrate: self.bitrates[t[1] as usize],
                    fps: self.fps[t[2] as usize],
                    load: self.loads[t[3] as usize],
                    viewers: self.viewers[t[4] as usize],
                    churn: self.churns[t[5] as usize],
                    fault: self.faults[t[6] as usize],
                },
            });
        }
        out
    }
}

/// Named scenario suites ranging from the curated ordered default (`common`) to managed explosions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Suite {
    /// Ordered most-common-first benchmark derived from the realistic ISP catalog (default).
    Common,
    /// Managed explosion: all realistic ISPs x realistic bitrates x non-degenerate loads.
    IspCapacity,
    /// Managed explosion: representative ISPs across all media/queues x viewer ISPs & transit tiers.
    ViewerMix,
    /// Managed explosion: representative ISPs x loads x churn lifecycle patterns.
    Churn,
    /// Managed explosion: representative ISPs x medium-appropriate mid-stream faults.
    Faults,
    /// Managed explosion: cellular/satellite/DSL ISPs x low bitrates x 30/60fps x mobile faults.
    Mobile,
    /// Constrained 2-way pairwise covering array across the full realistic 7-axis space.
    Pairwise,
    /// Deduplicated union of all 5 managed explosion slices (comprehensive realistic coverage).
    Comprehensive,
}

pub const ALL_SUITES: &[Suite] = &[
    Suite::Common,
    Suite::IspCapacity,
    Suite::ViewerMix,
    Suite::Churn,
    Suite::Faults,
    Suite::Mobile,
    Suite::Pairwise,
    Suite::Comprehensive,
];

impl Suite {
    pub const fn id(self) -> &'static str {
        match self {
            Self::Common => "common",
            Self::IspCapacity => "isp-capacity",
            Self::ViewerMix => "viewer-mix",
            Self::Churn => "churn",
            Self::Faults => "faults",
            Self::Mobile => "mobile",
            Self::Pairwise => "pairwise",
            Self::Comprehensive => "comprehensive",
        }
    }

    pub const fn summary(self) -> &'static str {
        match self {
            Self::Common => "Curated most-common-first default suite derived from ISP catalog",
            Self::IspCapacity => "Managed explosion: all realistic ISPs x bitrates x loads",
            Self::ViewerMix => "Managed explosion: representative ISPs x viewer ISPs & transit",
            Self::Churn => "Managed explosion: representative ISPs x loads x churn patterns",
            Self::Faults => "Managed explosion: representative ISPs x medium-appropriate faults",
            Self::Mobile => "Managed explosion: 3G/4G/5G/Starlink/VDSL x low bitrates x 30/60fps",
            Self::Pairwise => {
                "Constrained 2-way covering array over the entire realistic 7-axis space"
            }
            Self::Comprehensive => "Deduplicated union of all 5 managed explosion slices",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim().to_ascii_lowercase();
        match s.as_str() {
            "common" | "default" => Ok(Self::Common),
            "isp-capacity" | "capacity" => Ok(Self::IspCapacity),
            "viewer-mix" | "viewers" => Ok(Self::ViewerMix),
            "churn" => Ok(Self::Churn),
            "faults" | "fault" => Ok(Self::Faults),
            "mobile" | "irl" => Ok(Self::Mobile),
            "pairwise" => Ok(Self::Pairwise),
            "comprehensive" | "matrix" | "all" => Ok(Self::Comprehensive),
            _ => {
                let valid = ALL_SUITES
                    .iter()
                    .map(|x| x.id())
                    .collect::<Vec<_>>()
                    .join(", ");
                Err(format!("Unknown suite '{raw}'. Valid: {valid}"))
            }
        }
    }

    pub fn generate(self, max_viewers: usize, seed: u64) -> ExplosionResult {
        match self {
            Self::Common => common_suite(max_viewers),
            Self::IspCapacity => slice_isp_capacity(max_viewers),
            Self::ViewerMix => slice_viewer_mix(max_viewers),
            Self::Churn => slice_churn(max_viewers),
            Self::Faults => slice_faults(max_viewers),
            Self::Mobile => slice_mobile(max_viewers),
            Self::Pairwise => slice_pairwise(max_viewers, seed),
            Self::Comprehensive => slice_comprehensive(max_viewers),
        }
    }
}

/// Validates physical & real-world realism of a 7-axis scenario point without allocating.
/// Returns `Err(reason_code)` describing why an unrealistic combination was pruned.
pub fn validate_realism(spec: &ScenarioSpec, max_viewers: usize) -> Result<(), &'static str> {
    let cap = spec.uplink.mbps;
    let rate = spec.bitrate.kbps as f64 / 1_000.0;
    let resolved = spec
        .load
        .resolve_viewers(cap, spec.bitrate.kbps, max_viewers);
    let actual_ratio = (resolved as f64 * rate) / cap.max(0.1);

    // 1. Stream bitrate vs host uplink capacity & realistic access-medium envelope.
    let min_headroom_mult = match spec.load {
        Load::FixedViewers(1) => 1.30,
        _ => 1.90, // Multi-viewer P2P uplink should fit at least ~2 streams.
    };
    if rate * min_headroom_mult > cap * 1.05 {
        return Err("bitrate_too_high_for_uplink");
    }

    let max_medium_rate = spec.uplink.medium.max_bitrate_mbps(cap);
    if rate > max_medium_rate + 0.01 {
        return Err("bitrate_unrealistic_for_medium");
    }
    if (cap >= 50.0 && rate < 3.5) || (cap >= 300.0 && rate < 7.5) {
        return Err("bitrate_too_low_for_uplink");
    }

    // 2. FPS vs bitrate realism (2m is 30fps IRL; >=16m is 60fps).
    if spec.fps <= 30 && rate >= 16.0 {
        return Err("low_fps_on_high_bitrate");
    }
    if spec.fps >= 60 && rate <= 2.5 {
        return Err("high_fps_on_ultra_low_bitrate");
    }

    // 3. Load fraction feasibility: prevent silent max_viewers clamping or underflow.
    if let Load::Fraction(ratio) = spec.load {
        let raw_viewers = (cap * ratio) / rate.max(0.1);
        if raw_viewers > max_viewers as f64 * 1.15 {
            return Err("load_exceeds_max_viewers");
        }
        if raw_viewers < 0.75 {
            return Err("load_below_single_viewer");
        }
    }
    if actual_ratio > 1.08 {
        return Err("rounding_oversubscribes_uplink");
    }

    // 4. Viewer audience vs viewer count & homogeneous viewer-ISP feasibility.
    match spec.viewers {
        ViewerMix::Isolation | ViewerMix::Throttled | ViewerMix::Vpn1280 if resolved < 2 => {
            return Err("mix_requires_multiple_viewers");
        }
        ViewerMix::Mixed | ViewerMix::Diverse | ViewerMix::Global if resolved < 3 => {
            return Err("mixed_requires_three_viewers");
        }
        ViewerMix::Throttled if rate < 4.0 => {
            return Err("throttled_viewer_not_stressed_below_4m");
        }
        ViewerMix::Mobile if rate >= 32.0 => {
            return Err("mobile_audience_on_32m_stream");
        }
        ViewerMix::Isp(v_isp, _) if v_isp.downlink_mbps() < rate * 1.15 => {
            return Err("viewer_isp_downlink_below_bitrate");
        }
        _ => {}
    }

    // 5. Churn realism: thundering-herd burst needs >=3v; high churn cannot stack on saturation.
    match spec.churn {
        Churn::Burst if resolved < 3 => return Err("burst_requires_three_viewers"),
        Churn::DeadHandshake if resolved < 2 => {
            return Err("dead_handshake_requires_healthy_viewers");
        }
        Churn::EmptyToJoin if actual_ratio > 0.85 => {
            return Err("empty_to_join_stacked_with_saturation");
        }
        Churn::High if actual_ratio > 0.78 || cap < 30.0 => {
            return Err("high_churn_oversubscribes_uplink");
        }
        Churn::Low if ((resolved + 1) as f64 * rate) / cap.max(0.1) > 1.05 => {
            return Err("low_churn_oversubscribes_uplink");
        }
        _ => {}
    }

    // 6. Fault vs medium / load / viewer-count realism.
    if spec.fault != Fault::None && actual_ratio > 0.88 {
        return Err("fault_stacked_with_saturation");
    }
    match spec.fault {
        Fault::None | Fault::EncoderStall | Fault::HostBlackout | Fault::CgnatRebind => {}
        Fault::StarlinkHandoff => {
            if spec.uplink.medium != LinkMedium::Starlink {
                return Err("starlink_handoff_only_on_starlink");
            }
        }
        Fault::Contention => {
            if cap >= 1_000.0 {
                return Err("contention_unrealistic_on_1g_fiber");
            }
            if actual_ratio < 0.30 || actual_ratio > 0.85 {
                return Err("contention_outside_trigger_band");
            }
        }
        Fault::BgTab | Fault::Blackout => {
            if resolved < 2 {
                return Err("viewer_fault_requires_multiple_viewers");
            }
        }
        Fault::Chaos => {
            if actual_ratio > 0.70 || resolved < 2 {
                return Err("chaos_requires_headroom_and_viewers");
            }
            if spec.churn == Churn::High {
                return Err("chaos_stacked_with_high_churn");
            }
        }
    }

    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DedupKey {
    uplink: String,
    bitrate_kbps: u32,
    fps: u32,
    resolved_viewers: usize,
    viewers: String,
    churn: Churn,
    fault: Fault,
}

fn dedup_key(spec: &ScenarioSpec, max_viewers: usize) -> DedupKey {
    DedupKey {
        uplink: spec.uplink.id(),
        bitrate_kbps: spec.bitrate.kbps,
        fps: spec.fps,
        resolved_viewers: spec.load.resolve_viewers(
            spec.uplink.mbps,
            spec.bitrate.kbps,
            max_viewers,
        ),
        viewers: spec.viewers.id(),
        churn: spec.churn,
        fault: spec.fault,
    }
}

fn load_accuracy_error(spec: &ScenarioSpec, max_viewers: usize) -> f64 {
    let resolved = spec
        .load
        .resolve_viewers(spec.uplink.mbps, spec.bitrate.kbps, max_viewers);
    let actual =
        (resolved as f64 * (spec.bitrate.kbps as f64 / 1_000.0)) / spec.uplink.mbps.max(0.1);
    match spec.load {
        Load::Fraction(ratio) => (ratio - actual).abs(),
        Load::FixedViewers(_) => 0.0,
    }
}

fn insert_deduped(
    entries: &mut Vec<SuiteEntry>,
    seen: &mut HashMap<DedupKey, usize>,
    deduped: &mut usize,
    entry: SuiteEntry,
    max_viewers: usize,
) {
    let key = dedup_key(&entry.spec, max_viewers);
    if let Some(&idx) = seen.get(&key) {
        *deduped += 1;
        // Prefer the load label whose nominal ratio best matches actual link utilization.
        if load_accuracy_error(&entry.spec, max_viewers) + 1e-6
            < load_accuracy_error(&entries[idx].spec, max_viewers)
        {
            entries[idx] = entry;
        }
    } else {
        seen.insert(key, entries.len());
        entries.push(entry);
    }
}

fn merge_explosions(parts: Vec<ExplosionResult>, max_viewers: usize) -> ExplosionResult {
    let mut merged = ExplosionResult {
        entries: Vec::new(),
        raw_candidates: 0,
        pruned_by_reason: BTreeMap::new(),
        deduped: 0,
    };
    let mut seen: HashMap<DedupKey, usize> = HashMap::new();
    for part in parts {
        merged.raw_candidates += part.raw_candidates;
        merged.deduped += part.deduped;
        for (k, v) in part.pruned_by_reason {
            *merged.pruned_by_reason.entry(k).or_insert(0) += v;
        }
        for entry in part.entries {
            insert_deduped(
                &mut merged.entries,
                &mut seen,
                &mut merged.deduped,
                entry,
                max_viewers,
            );
        }
    }
    merged
}

/// Exact greedy set-cover over all 2-way pairs present in `valid`.
fn cover_valid_pairs(sizes: &[usize; 7], valid: &[[u16; 7]], seed: u64) -> Vec<[u16; 7]> {
    let mut pair_offsets = [[0usize; 7]; 7];
    let mut total_slots = 0usize;
    for i in 0..7 {
        for j in (i + 1)..7 {
            pair_offsets[i][j] = total_slots;
            total_slots += sizes[i] * sizes[j];
        }
    }

    let pair_id = |t: &[u16; 7], i: usize, j: usize| -> usize {
        pair_offsets[i][j] + t[i] as usize * sizes[j] + t[j] as usize
    };

    let mut uncovered = vec![false; total_slots];
    let mut remaining = 0usize;
    for t in valid {
        for i in 0..7 {
            for j in (i + 1)..7 {
                let idx = pair_id(t, i, j);
                if !uncovered[idx] {
                    uncovered[idx] = true;
                    remaining += 1;
                }
            }
        }
    }

    let mut chosen: Vec<[u16; 7]> = Vec::new();
    let mut round = 0u64;

    while remaining > 0 {
        let anchor_slot = uncovered.iter().position(|&u| u).unwrap();
        let (ai, aa, aj, ab) = decode_pair(anchor_slot, sizes, &pair_offsets);

        let mut best_tuple = valid[0];
        let mut best_gain = 0usize;
        let mut best_tie = u64::MAX;

        for t in valid {
            if t[ai] != aa || t[aj] != ab {
                continue;
            }
            let mut gain = 0usize;
            for i in 0..7 {
                for j in (i + 1)..7 {
                    if uncovered[pair_id(t, i, j)] {
                        gain += 1;
                    }
                }
            }
            let tie = tuple_hash(t, seed.wrapping_add(round));
            if gain > best_gain || (gain == best_gain && tie < best_tie) {
                best_gain = gain;
                best_tuple = *t;
                best_tie = tie;
            }
        }

        for i in 0..7 {
            for j in (i + 1)..7 {
                let idx = pair_id(&best_tuple, i, j);
                if uncovered[idx] {
                    uncovered[idx] = false;
                    remaining -= 1;
                }
            }
        }
        chosen.push(best_tuple);
        round += 1;
    }

    chosen
}

fn decode_pair(
    slot: usize,
    sizes: &[usize; 7],
    offsets: &[[usize; 7]; 7],
) -> (usize, u16, usize, u16) {
    for i in 0..7 {
        for j in (i + 1)..7 {
            let start = offsets[i][j];
            let len = sizes[i] * sizes[j];
            if slot >= start && slot < start + len {
                let rel = slot - start;
                return (i, (rel / sizes[j]) as u16, j, (rel % sizes[j]) as u16);
            }
        }
    }
    unreachable!("pair slot out of bounds");
}

fn tuple_hash(t: &[u16; 7], salt: u64) -> u64 {
    let mut h = salt ^ 0x9E37_79B9_7F4A_7C15;
    for &v in t {
        h ^= v as u64;
        h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        h ^= h >> 31;
    }
    h
}

/// Representative ISP subset derived directly from `Uplink::all()` covering all media,
/// all 3 queue modes (`fifo`, `aqm/pie`, `policed`), and all MTU paths (`1280`, `1420`, `1492`, `1500`).
fn representative_isps() -> Vec<Uplink> {
    const IDS: &[&str] = &[
        "3g-10m",
        "4g-30m",
        "5g-50m",
        "starlink-20m",
        "vdsl-20m",
        "cable-20m",
        "cable-50m",
        "cable-pie-50m",
        "copper-100m",
        "wifi24-50m",
        "wifi-100m",
        "vpn-100m",
        "fiber-100m",
        "fiber-policed-100m",
        "fiber-300m",
    ];
    let catalog = Uplink::all();
    IDS.iter()
        .map(|id| {
            catalog
                .iter()
                .find(|u| u.id() == *id)
                .copied()
                .unwrap_or_else(|| panic!("representative ISP '{id}' missing from catalog"))
        })
        .collect()
}

/// Primary everyday bitrate & fps for a given host ISP (used when sweeping orthogonal axes).
fn canonical_stream_for(isp: &Uplink) -> (Bitrate, u32) {
    if isp.mbps <= 15.0 {
        (Bitrate { kbps: 2_000 }, 30)
    } else if isp.mbps <= 30.0 {
        (Bitrate { kbps: 4_000 }, 60)
    } else if isp.mbps <= 100.0 {
        (Bitrate { kbps: 8_000 }, 60)
    } else {
        (Bitrate { kbps: 16_000 }, 60)
    }
}

fn slice_isp_capacity(max_viewers: usize) -> ExplosionResult {
    let isps = Uplink::all();
    let loads = [
        Load::Fraction(0.20),
        Load::Fraction(0.60),
        Load::Fraction(0.80),
        Load::Fraction(1.00),
    ];
    let low_br = [Bitrate { kbps: 2_000 }];
    let std_br = [
        Bitrate { kbps: 4_000 },
        Bitrate { kbps: 8_000 },
        Bitrate { kbps: 16_000 },
        Bitrate { kbps: 24_000 },
        Bitrate { kbps: 32_000 },
    ];

    let p1 = AxisGrid {
        uplinks: &isps,
        bitrates: &low_br,
        fps: &[30],
        loads: &loads,
        viewers: &[ViewerMix::Wired],
        churns: &[Churn::Steady],
        faults: &[Fault::None],
    }
    .explode_realistic("isp-capacity", max_viewers);

    let p2 = AxisGrid {
        uplinks: &isps,
        bitrates: &std_br,
        fps: &[60],
        loads: &loads,
        viewers: &[ViewerMix::Wired],
        churns: &[Churn::Steady],
        faults: &[Fault::None],
    }
    .explode_realistic("isp-capacity", max_viewers);

    merge_explosions(vec![p1, p2], max_viewers)
}

fn slice_viewer_mix(max_viewers: usize) -> ExplosionResult {
    let mut mixes = ViewerMix::all();
    mixes.push(ViewerMix::Isp(
        Uplink::canonical(LinkMedium::Vdsl, QueueMode::Fifo, 20.0),
        TransitTier::Regional,
    ));
    mixes.push(ViewerMix::Isp(
        Uplink::canonical(LinkMedium::FourG, QueueMode::Fifo, 30.0),
        TransitTier::Intercontinental,
    ));
    mixes.push(ViewerMix::Isp(
        Uplink::canonical(LinkMedium::Fiber, QueueMode::Fifo, 100.0),
        TransitTier::CongestedPeering,
    ));

    let load = [Load::Fraction(0.60)];
    let parts = representative_isps()
        .into_iter()
        .map(|isp| {
            let (br, fps) = canonical_stream_for(&isp);
            AxisGrid {
                uplinks: &[isp],
                bitrates: &[br],
                fps: &[fps],
                loads: &load,
                viewers: &mixes,
                churns: &[Churn::Steady],
                faults: &[Fault::None],
            }
            .explode_realistic("viewer-mix", max_viewers)
        })
        .collect();
    merge_explosions(parts, max_viewers)
}

fn slice_churn(max_viewers: usize) -> ExplosionResult {
    let loads = [Load::Fraction(0.60), Load::Fraction(0.80)];
    let churns: Vec<Churn> = ALL_CHURNS
        .iter()
        .copied()
        .filter(|&c| c != Churn::Steady)
        .collect();
    let parts = representative_isps()
        .into_iter()
        .map(|isp| {
            let (br, fps) = canonical_stream_for(&isp);
            AxisGrid {
                uplinks: &[isp],
                bitrates: &[br],
                fps: &[fps],
                loads: &loads,
                viewers: &[ViewerMix::Mixed],
                churns: &churns,
                faults: &[Fault::None],
            }
            .explode_realistic("churn", max_viewers)
        })
        .collect();
    merge_explosions(parts, max_viewers)
}

fn slice_faults(max_viewers: usize) -> ExplosionResult {
    let load = [Load::Fraction(0.60)];
    let faults: Vec<Fault> = ALL_FAULTS
        .iter()
        .copied()
        .filter(|&f| f != Fault::None)
        .collect();
    let parts = representative_isps()
        .into_iter()
        .map(|isp| {
            let (br, fps) = canonical_stream_for(&isp);
            AxisGrid {
                uplinks: &[isp],
                bitrates: &[br],
                fps: &[fps],
                loads: &load,
                viewers: &[ViewerMix::Mixed],
                churns: &[Churn::Steady],
                faults: &faults,
            }
            .explode_realistic("faults", max_viewers)
        })
        .collect();
    merge_explosions(parts, max_viewers)
}

fn slice_mobile(max_viewers: usize) -> ExplosionResult {
    let mobile_isps: Vec<Uplink> = Uplink::all()
        .into_iter()
        .filter(|u| {
            matches!(
                u.medium,
                LinkMedium::ThreeG
                    | LinkMedium::FourG
                    | LinkMedium::FiveG
                    | LinkMedium::Starlink
                    | LinkMedium::Vdsl
            )
        })
        .collect();
    let bitrates = [
        Bitrate { kbps: 2_000 },
        Bitrate { kbps: 4_000 },
        Bitrate { kbps: 8_000 },
    ];
    let loads = [Load::Fraction(0.60)];

    let mut parts = vec![
        AxisGrid {
            uplinks: &mobile_isps,
            bitrates: &bitrates,
            fps: &[30, 60],
            loads: &loads,
            viewers: &[ViewerMix::Mixed],
            churns: &[Churn::Steady],
            faults: &[Fault::None],
        }
        .explode_realistic("mobile", max_viewers),
    ];

    let faults = [
        Fault::None,
        Fault::CgnatRebind,
        Fault::HostBlackout,
        Fault::StarlinkHandoff,
    ];
    for isp in mobile_isps {
        let (br, fps) = canonical_stream_for(&isp);
        parts.push(
            AxisGrid {
                uplinks: &[isp],
                bitrates: &[br],
                fps: &[fps],
                loads: &loads,
                viewers: &[ViewerMix::Mobile],
                churns: &[Churn::Steady],
                faults: &faults,
            }
            .explode_realistic("mobile", max_viewers),
        );
    }

    merge_explosions(parts, max_viewers)
}

fn slice_pairwise(max_viewers: usize, seed: u64) -> ExplosionResult {
    let isps = Uplink::all();
    let bitrates = Bitrate::all();
    let loads = Load::all();
    let viewers = ViewerMix::all();
    let churns = Churn::all();
    let faults = Fault::all();
    AxisGrid {
        uplinks: &isps,
        bitrates: &bitrates,
        fps: &[30, 60],
        loads: &loads,
        viewers: &viewers,
        churns: &churns,
        faults: &faults,
    }
    .constrained_pairwise(max_viewers, seed)
}

fn slice_comprehensive(max_viewers: usize) -> ExplosionResult {
    merge_explosions(
        vec![
            slice_isp_capacity(max_viewers),
            slice_viewer_mix(max_viewers),
            slice_churn(max_viewers),
            slice_faults(max_viewers),
            slice_mobile(max_viewers),
        ],
        max_viewers,
    )
}

struct CuratedRow {
    tag: &'static str,
    tier: &'static str,
    uplink: &'static str,
    bitrate: &'static str,
    fps: u32,
    load: &'static str,
    viewers: &'static str,
    churn: Churn,
    fault: Fault,
}

macro_rules! row {
    ($tag:expr, $tier:expr, $uplink:expr, $bitrate:expr, $fps:expr, $load:expr, $viewers:expr, $churn:expr, $fault:expr) => {
        CuratedRow {
            tag: $tag,
            tier: $tier,
            uplink: $uplink,
            bitrate: $bitrate,
            fps: $fps,
            load: $load,
            viewers: $viewers,
            churn: $churn,
            fault: $fault,
        }
    };
}

/// Curated default suite ordered from most common everyday real-world `tiwi` usage down to
/// rarer ISP/mobile/satellite/edge stress cases. Every scenario inherits its ISP from
/// `Uplink::all()` and is verified against `validate_realism`.
fn common_suite(max_viewers: usize) -> ExplosionResult {
    use Churn as C;
    use Fault as F;

    #[rustfmt::skip]
    const ROWS: &[CuratedRow] = &[
        // Tier 1: Everyday home streaming (1-on-1, friends, fiber/cable/VDSL/Wi-Fi/VPN)
        row!("home-1v-screenshare",     "1-home",        "fiber-100m",         "8m",  60, "1v",  "wired",                 C::Steady,        F::None),
        row!("home-3v-friends",         "1-home",        "cable-20m",          "4m",  60, "3v",  "mixed",                 C::Steady,        F::None),
        row!("home-fiber-100m",         "1-home",        "fiber-100m",         "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-diverse-isps",       "1-home",        "fiber-100m",         "8m",  60, "3/5", "diverse",               C::Steady,        F::None),
        row!("home-copper-100m",        "1-home",        "copper-100m",        "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-wifi-100m",          "1-home",        "wifi-100m",          "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-wifi24-50m",         "1-home",        "wifi24-50m",         "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-vpn-100m",           "1-home",        "vpn-100m",           "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-fiber-300m-hq",      "1-home",        "fiber-300m",         "16m", 60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-fiber-1g-4k",        "1-home",        "fiber-1g",           "24m", 60, "2/5", "mixed",                 C::Steady,        F::None),
        row!("home-cable-50m",          "1-home",        "cable-50m",          "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-cable-35m-us",       "1-home",        "cable-35m",          "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-cable-10m-us",       "1-home",        "cable-10m",          "4m",  60, "2v",  "wired",                 C::Steady,        F::None),
        row!("home-cable-pie-50m",      "1-home",        "cable-pie-50m",      "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-vdsl-20m",           "1-home",        "vdsl-20m",           "4m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("home-vdsl-10m",           "1-home",        "vdsl-10m",           "4m",  60, "2v",  "wired",                 C::Steady,        F::None),
        // Tier 2: ISP policing, SQM/AQM & uplink capacity ceiling
        row!("isp-fiber-policed-100m",  "2-isp-queue",   "fiber-policed-100m", "8m",  60, "4/5", "wired",                 C::Steady,        F::None),
        row!("isp-fiber-policed-300m",  "2-isp-queue",   "fiber-policed-300m", "16m", 60, "4/5", "wired",                 C::Steady,        F::None),
        row!("isp-copper-policed-100m", "2-isp-queue",   "copper-policed-100m","8m",  60, "4/5", "mixed",                 C::Steady,        F::None),
        row!("isp-wifi-policed-100m",   "2-isp-queue",   "wifi-policed-100m",  "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("isp-fiber-aqm-300m-sat",  "2-isp-queue",   "fiber-aqm-300m",     "16m", 60, "5/5", "wired",                 C::Steady,        F::None),
        row!("isp-cable-50m-sat",       "2-isp-queue",   "cable-50m",          "8m",  60, "5/5", "wired",                 C::Steady,        F::None),
        row!("isp-fiber-100m-sat",      "2-isp-queue",   "fiber-100m",         "16m", 60, "5/5", "wired",                 C::Steady,        F::None),
        // Tier 3: Viewer ISPs, inter-country transit peering & per-viewer isolation
        row!("viewers-global-audience", "3-viewers",     "fiber-100m",         "8m",  60, "3/5", "global",                C::Steady,        F::None),
        row!("viewers-mobile-audience", "3-viewers",     "fiber-100m",         "8m",  60, "3/5", "mobile",                C::Steady,        F::None),
        row!("viewers-isolation-fiber", "3-viewers",     "fiber-100m",         "8m",  60, "3/5", "isolation",             C::Steady,        F::None),
        row!("viewers-isolation-policed","3-viewers",    "fiber-policed-100m", "8m",  60, "3/5", "isolation",             C::Steady,        F::None),
        row!("viewers-throttled-hotel", "3-viewers",     "fiber-300m",         "16m", 60, "2/5", "throttled",             C::Steady,        F::None),
        row!("viewers-intl-submarine",  "3-viewers",     "fiber-300m",         "8m",  60, "2/5", "intl",                  C::Steady,        F::None),
        row!("viewers-congested-peering","3-viewers",    "fiber-100m",         "8m",  60, "3/5", "peering",               C::Steady,        F::None),
        row!("viewers-cross-isp-vdsl",  "3-viewers",     "cable-50m",          "8m",  60, "3/5", "isp:vdsl-20m@regional", C::Steady,        F::None),
        row!("viewers-vpn-1280-pppoe",  "3-viewers",     "vdsl-20m",           "4m",  60, "3/5", "vpn-1280",              C::Steady,        F::None),
        row!("viewers-asym-rtcp",       "3-viewers",     "fiber-100m",         "8m",  60, "3/5", "asym-rtcp",             C::Steady,        F::None),
        // Tier 4: Audience lifecycle & churn
        row!("churn-discord-burst",     "4-churn",       "fiber-100m",         "8m",  60, "4/5", "mixed",                 C::Burst,         F::None),
        row!("churn-empty-rejoin",      "4-churn",       "fiber-100m",         "8m",  60, "4v",  "mixed",                 C::EmptyToJoin,   F::None),
        row!("churn-dead-handshake",    "4-churn",       "fiber-100m",         "8m",  60, "4v",  "mixed",                 C::DeadHandshake, F::None),
        row!("churn-high-policed",      "4-churn",       "fiber-policed-100m", "8m",  60, "3/5", "mixed",                 C::High,          F::None),
        row!("churn-high-fiber-300m",   "4-churn",       "fiber-300m",         "16m", 60, "3/5", "mixed",                 C::High,          F::None),
        // Tier 5: Everyday mid-stream faults & recovery
        row!("fault-bg-tab",            "5-faults",      "fiber-100m",         "8m",  60, "3/5", "mixed",                 C::Steady,        F::BgTab),
        row!("fault-cgnat-rebind",      "5-faults",      "fiber-100m",         "8m",  60, "3/5", "mobile",                C::Steady,        F::CgnatRebind),
        row!("fault-viewer-blackout",   "5-faults",      "fiber-100m",         "8m",  60, "3/5", "mixed",                 C::Steady,        F::Blackout),
        row!("fault-host-blackout",     "5-faults",      "wifi-100m",          "8m",  60, "3/5", "mixed",                 C::Steady,        F::HostBlackout),
        row!("fault-home-contention",   "5-faults",      "cable-50m",          "8m",  60, "3/5", "mixed",                 C::Steady,        F::Contention),
        row!("fault-encoder-stall",     "5-faults",      "copper-100m",        "8m",  60, "3/5", "mixed",                 C::Steady,        F::EncoderStall),
        // Tier 6: Mobile IRL, satellite & hard edge cases
        row!("mobile-5g-50m",           "6-mobile-edge", "5g-50m",             "8m",  60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("mobile-4g-30m-rebind",    "6-mobile-edge", "4g-30m",             "4m",  60, "3/5", "mixed",                 C::Steady,        F::CgnatRebind),
        row!("mobile-4g-policed-30m",   "6-mobile-edge", "4g-policed-30m",     "4m",  30, "4/5", "mixed",                 C::Steady,        F::None),
        row!("mobile-3g-10m-irl",       "6-mobile-edge", "3g-10m",             "2m",  30, "3/5", "wifi",                  C::Steady,        F::None),
        row!("satellite-starlink",      "6-mobile-edge", "starlink-20m",       "4m",  60, "3/5", "mixed",                 C::Steady,        F::StarlinkHandoff),
        row!("edge-fiber-1g-32m",       "6-mobile-edge", "fiber-1g",           "32m", 60, "3/5", "mixed",                 C::Steady,        F::None),
        row!("edge-chaos-wifi24",       "6-mobile-edge", "wifi24-100m",        "8m",  60, "2/5", "isolation",             C::Low,           F::Chaos),
    ];

    let catalog = Uplink::all();
    let mut result = ExplosionResult {
        entries: Vec::with_capacity(ROWS.len()),
        raw_candidates: ROWS.len(),
        pruned_by_reason: BTreeMap::new(),
        deduped: 0,
    };

    for r in ROWS {
        let uplink = catalog
            .iter()
            .find(|u| u.id() == r.uplink)
            .copied()
            .unwrap_or_else(|| panic!("common suite ISP '{}' not in Uplink::all()", r.uplink));
        let spec = ScenarioSpec {
            uplink,
            bitrate: Bitrate::parse(r.bitrate).unwrap(),
            fps: r.fps,
            load: Load::parse(r.load).unwrap(),
            viewers: ViewerMix::parse(r.viewers).unwrap(),
            churn: r.churn,
            fault: r.fault,
        };
        if let Err(reason) = validate_realism(&spec, max_viewers) {
            *result.pruned_by_reason.entry(reason).or_insert(0) += 1;
            continue;
        }
        result.entries.push(SuiteEntry {
            tag: Some(r.tag.to_string()),
            tier: r.tier,
            spec,
        });
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::scenario::ALL_MEDIA;

    #[test]
    fn common_suite_is_100pct_realistic_and_covers_every_axis_feature() {
        let res = Suite::Common.generate(24, 42);
        assert_eq!(
            res.pruned_total(),
            0,
            "common suite should have zero pruned entries, got: {:?}",
            res.pruned_by_reason
        );
        assert!(res.entries.len() >= 35);

        let catalog_ids: Vec<String> = Uplink::all().into_iter().map(|u| u.id()).collect();
        for e in &res.entries {
            assert!(
                catalog_ids.contains(&e.spec.uplink.id()),
                "common entry {:?} uses non-catalog uplink {}",
                e.tag,
                e.spec.uplink.id()
            );
            assert!(validate_realism(&e.spec, 24).is_ok());
        }

        for &m in ALL_MEDIA {
            assert!(
                res.entries.iter().any(|e| e.spec.uplink.medium == m),
                "common suite missing medium {}",
                m.id()
            );
        }
        for q in [QueueMode::Fifo, QueueMode::Aqm, QueueMode::Policed] {
            assert!(
                res.entries.iter().any(|e| e.spec.uplink.queue == q),
                "common suite missing queue {:?}",
                q
            );
        }
        for &c in ALL_CHURNS {
            assert!(
                res.entries.iter().any(|e| e.spec.churn == c),
                "common suite missing churn {}",
                c.id()
            );
        }
        for &f in ALL_FAULTS {
            assert!(
                res.entries.iter().any(|e| e.spec.fault == f),
                "common suite missing fault {}",
                f.id()
            );
        }
        for mix in ViewerMix::all() {
            assert!(
                res.entries.iter().any(|e| e.spec.viewers == mix),
                "common suite missing viewer mix {}",
                mix.id()
            );
        }
    }

    #[test]
    fn realism_pruner_rejects_known_nonsensical_combos() {
        let check = |up: &str, br: &str, fps: u32, ld: &str, vw: &str, c: Churn, f: Fault| {
            let spec = ScenarioSpec {
                uplink: Uplink::parse(up).unwrap(),
                bitrate: Bitrate::parse(br).unwrap(),
                fps,
                load: Load::parse(ld).unwrap(),
                viewers: ViewerMix::parse(vw).unwrap(),
                churn: c,
                fault: f,
            };
            validate_realism(&spec, 24)
        };

        assert!(
            check(
                "3g-10m",
                "32m",
                60,
                "3/5",
                "wired",
                Churn::Steady,
                Fault::None
            )
            .is_err()
        );
        assert!(
            check(
                "fiber-1g",
                "16m",
                60,
                "1/5",
                "wired",
                Churn::Steady,
                Fault::StarlinkHandoff
            )
            .is_err()
        );
        assert!(
            check(
                "fiber-1g",
                "8m",
                60,
                "4/5",
                "wired",
                Churn::Steady,
                Fault::None
            )
            .is_err()
        );
        assert!(
            check(
                "fiber-300m",
                "24m",
                60,
                "2/5",
                "isp:3g-10m",
                Churn::Steady,
                Fault::None
            )
            .is_err()
        );
        assert!(
            check(
                "cable-50m",
                "8m",
                60,
                "5/5",
                "wired",
                Churn::Steady,
                Fault::Contention
            )
            .is_err()
        );
        assert!(
            check(
                "starlink-20m",
                "4m",
                60,
                "3/5",
                "mixed",
                Churn::Steady,
                Fault::StarlinkHandoff
            )
            .is_ok()
        );
        assert!(
            check(
                "3g-10m",
                "2m",
                30,
                "3/5",
                "wifi",
                Churn::Steady,
                Fault::None
            )
            .is_ok()
        );
    }

    #[test]
    fn constrained_pairwise_covers_every_feasible_pair_with_zero_invalid() {
        let uplinks = [
            Uplink::parse("3g-10m").unwrap(),
            Uplink::parse("starlink-20m").unwrap(),
            Uplink::parse("fiber-100m").unwrap(),
        ];
        let bitrates = [
            Bitrate::parse("2m").unwrap(),
            Bitrate::parse("4m").unwrap(),
            Bitrate::parse("16m").unwrap(),
        ];
        let loads = [Load::parse("3/5").unwrap(), Load::parse("4/5").unwrap()];
        let viewers = [ViewerMix::Wired, ViewerMix::Mixed];
        let churns = [Churn::Steady, Churn::Burst];
        let faults = [Fault::None, Fault::StarlinkHandoff];

        let res = AxisGrid {
            uplinks: &uplinks,
            bitrates: &bitrates,
            fps: &[30, 60],
            loads: &loads,
            viewers: &viewers,
            churns: &churns,
            faults: &faults,
        }
        .constrained_pairwise(24, 42);

        assert!(!res.entries.is_empty());
        assert!(res.pruned_total() > 0);
        for e in &res.entries {
            assert!(validate_realism(&e.spec, 24).is_ok());
        }
        assert!(
            res.entries
                .iter()
                .any(|e| e.spec.fault == Fault::StarlinkHandoff
                    && e.spec.uplink.medium == LinkMedium::Starlink)
        );
        assert!(
            !res.entries
                .iter()
                .any(|e| e.spec.fault == Fault::StarlinkHandoff
                    && e.spec.uplink.medium != LinkMedium::Starlink)
        );
    }

    #[test]
    fn comprehensive_suite_is_deduplicated_and_realistic() {
        let res = Suite::Comprehensive.generate(24, 42);
        assert!(res.entries.len() >= 150, "got {}", res.entries.len());
        assert!(res.pruned_total() > 0);
        let mut keys = std::collections::HashSet::new();
        for e in &res.entries {
            assert!(validate_realism(&e.spec, 24).is_ok());
            assert!(keys.insert(dedup_key(&e.spec, 24)));
        }
    }
}
