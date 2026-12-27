//! Fixed-horizon evidence from the bounded, per-key eviction observations.
//! These cohorts describe recorded demand, not a counterfactual policy winner.

use anyhow::{Result, anyhow, ensure};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

/// One observation per key: latest live eviction or first shadow-only sweep.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictionEvidenceCohort {
    pub observations: u64,
    pub immature: u64,
    pub invalid: u64,
    pub mature: u64,
    pub unknown_compile_cost: u64,
    pub demand_within_horizon_lower: u64,
    pub demand_within_horizon_upper: u64,
    pub known_cost_logical_bytes: u64,
    /// Gross measured compile cost of known-cost observations, including
    /// those without recorded demand. Cache-serving cost was not recorded.
    pub gross_compile_cost_ms: u64,
    pub demanded_gross_compile_cost_ms_lower: u64,
    pub demanded_gross_compile_cost_ms_upper: u64,
}

impl EvictionEvidenceCohort {
    /// Logical entry bytes include shared blobs. This is not cost per byte
    /// physically reclaimed, and unknown compile costs are excluded.
    pub fn demanded_cost_ms_per_logical_gib(&self) -> Option<(f64, f64)> {
        if self.known_cost_logical_bytes == 0 {
            return None;
        }
        let scale = 1_073_741_824.0 / self.known_cost_logical_bytes as f64;
        Some((
            self.demanded_gross_compile_cost_ms_lower as f64 * scale,
            self.demanded_gross_compile_cost_ms_upper as f64 * scale,
        ))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvictionHorizonEvidence {
    pub as_of_unix_secs: i64,
    pub horizon_secs: u64,
    pub live_shadow_agreed: EvictionEvidenceCohort,
    pub live_shadow_kept: EvictionEvidenceCohort,
    pub shadow_only: EvictionEvidenceCohort,
}

struct Observation {
    start: Option<i64>,
    demand: Option<i64>,
    has_demand: bool,
    size: i64,
    cost: i64,
    stamped_hit: Option<i64>,
    later_eviction: Option<i64>,
    later_hit_count_rose: bool,
}

fn observe(
    cohort: &mut EvictionEvidenceCohort,
    row: Observation,
    shadow: bool,
    as_of: i64,
    horizon: i64,
) {
    cohort.observations += 1;
    let Some(start) = row.start.filter(|start| *start <= as_of) else {
        cohort.invalid += 1;
        return;
    };
    if row.has_demand
        && row
            .demand
            .is_none_or(|demand| demand < start || demand > as_of)
    {
        cohort.invalid += 1;
        return;
    }
    let Some(end) = start.checked_add(horizon).filter(|end| *end <= as_of) else {
        cohort.immature += 1;
        return;
    };
    cohort.mature += 1;
    let demand = row.demand.is_some_and(|demand| demand <= end);
    // A timestamped hit, or an increased hit count captured by a later
    // eviction within the horizon, proves at least one request. Later stamps
    // cannot disprove earlier requests: counters are throttled and overwritten.
    let observed_hit = row
        .stamped_hit
        .is_some_and(|hit| hit >= start && hit <= end)
        || (row.later_hit_count_rose && row.later_eviction.is_some_and(|eviction| eviction <= end));
    let lower = demand || (shadow && observed_hit);
    let upper = lower || shadow;
    cohort.demand_within_horizon_lower += u64::from(lower);
    cohort.demand_within_horizon_upper += u64::from(upper);
    if row.cost <= 0 {
        cohort.unknown_compile_cost += 1;
        return;
    }
    let cost = row.cost as u64;
    cohort.known_cost_logical_bytes = cohort
        .known_cost_logical_bytes
        .saturating_add(row.size.max(0) as u64);
    cohort.gross_compile_cost_ms = cohort.gross_compile_cost_ms.saturating_add(cost);
    if lower {
        cohort.demanded_gross_compile_cost_ms_lower = cohort
            .demanded_gross_compile_cost_ms_lower
            .saturating_add(cost);
    }
    if upper {
        cohort.demanded_gross_compile_cost_ms_upper = cohort
            .demanded_gross_compile_cost_ms_upper
            .saturating_add(cost);
    }
}

/// Only sweeps of the current live policy count: victims of an earlier
/// ranking say nothing about this one.
///
/// All queries run against `aux`, which owns the eviction tombstones and
/// shadow-victim rows. When the index is sharded, `entries` is split across
/// `entry_shards`, so the shadow-victim rows are joined with entry hit counts
/// read from every shard instead of SQL-joining one `entries` table.
#[cfg(test)]
pub(crate) fn read(
    db: &Connection,
    as_of_unix_secs: i64,
    horizon_secs: u64,
) -> Result<EvictionHorizonEvidence> {
    read_with_entry_shards(db, &[db], as_of_unix_secs, horizon_secs)
}

pub(crate) fn read_with_entry_shards(
    aux: &Connection,
    entry_shards: &[&Connection],
    as_of_unix_secs: i64,
    horizon_secs: u64,
) -> Result<EvictionHorizonEvidence> {
    ensure!(
        horizon_secs > 0,
        "eviction observation horizon must be positive"
    );
    let horizon = i64::try_from(horizon_secs)
        .map_err(|_| anyhow!("eviction observation horizon is too large"))?;
    let mut report = EvictionHorizonEvidence {
        as_of_unix_secs,
        horizon_secs,
        ..Default::default()
    };
    let mut query = aux.prepare(
        "SELECT CASE shadow_would_evict WHEN 1 THEN 0 ELSE 1 END,
                unixepoch(evicted_at), unixepoch(demanded_at), demanded_at IS NOT NULL,
                size, compile_time_ms, NULL, NULL, 0
           FROM eviction_tombstones
          WHERE policy = ?1
            AND shadow_policy = 'value-density' AND shadow_would_evict IN (0, 1)",
    )?;
    let rows = query.query_map([crate::eviction::SIZE_PRESSURE_POLICY], |row| {
        Ok((
            row.get::<_, u8>(0)?,
            Observation {
                start: row.get(1)?,
                demand: row.get(2)?,
                has_demand: row.get(3)?,
                size: row.get(4)?,
                cost: row.get(5)?,
                stamped_hit: row.get(6)?,
                later_eviction: row.get(7)?,
                later_hit_count_rose: row.get(8)?,
            },
        ))
    })?;
    for row in rows {
        let (kind, observation) = row?;
        let cohort = match kind {
            0 => &mut report.live_shadow_agreed,
            1 => &mut report.live_shadow_kept,
            _ => &mut report.shadow_only,
        };
        observe(cohort, observation, kind == 2, as_of_unix_secs, horizon);
    }

    // Shadow-only observations. Tombstones live beside `shadow_victims` in the
    // auxiliary shard; entry hit counts come from whichever shard holds the
    // key, so read the shadow rows first and resolve entries across shards.
    struct ShadowRow {
        key: String,
        start: Option<i64>,
        demand: Option<i64>,
        has_demand: bool,
        size: i64,
        cost: i64,
        tombstone_hit_count: i64,
        later_eviction: Option<i64>,
        victim_hit_count: i64,
    }
    let mut shadow_rows = Vec::new();
    {
        let mut shadow_query = aux.prepare(
            "SELECT sv.cache_key, unixepoch(sv.swept_at), unixepoch(t.demanded_at),
                    t.demanded_at IS NOT NULL, sv.size, sv.compile_time_ms,
                    COALESCE(t.hit_count, 0), unixepoch(t.evicted_at), sv.hit_count
               FROM shadow_victims sv
               LEFT JOIN eviction_tombstones t ON t.cache_key = sv.cache_key
                                             AND t.evicted_at >= sv.swept_at
              WHERE sv.live_policy = ?1 AND sv.shadow_policy = 'value-density'",
        )?;
        let rows = shadow_query.query_map([crate::eviction::SIZE_PRESSURE_POLICY], |row| {
            Ok(ShadowRow {
                key: row.get(0)?,
                start: row.get(1)?,
                demand: row.get(2)?,
                has_demand: row.get(3)?,
                size: row.get(4)?,
                cost: row.get(5)?,
                tombstone_hit_count: row.get(6)?,
                later_eviction: row.get(7)?,
                victim_hit_count: row.get(8)?,
            })
        })?;
        for row in rows {
            shadow_rows.push(row?);
        }
    }
    if !shadow_rows.is_empty() {
        let keys: Vec<String> = shadow_rows.iter().map(|row| row.key.clone()).collect();
        let entries = entry_hit_stats(entry_shards, &keys)?;
        for row in shadow_rows {
            let (entry_hits, entry_last_accessed) =
                entries.get(&row.key).copied().unwrap_or((0, None));
            let stamped_hit = (entry_hits > row.victim_hit_count)
                .then_some(entry_last_accessed)
                .flatten();
            observe(
                &mut report.shadow_only,
                Observation {
                    start: row.start,
                    demand: row.demand,
                    has_demand: row.has_demand,
                    size: row.size,
                    cost: row.cost,
                    stamped_hit,
                    later_eviction: row.later_eviction,
                    later_hit_count_rose: row.tombstone_hit_count > row.victim_hit_count,
                },
                true,
                as_of_unix_secs,
                horizon,
            );
        }
    }
    Ok(report)
}

/// Entry hit count and last-access unix time for `keys`, aggregated across all
/// index shards. Missing keys are absent from the map.
pub(crate) fn entry_hit_stats(
    entry_shards: &[&Connection],
    keys: &[String],
) -> Result<std::collections::HashMap<String, (i64, Option<i64>)>> {
    const CHUNK: usize = 500;
    let mut stats = std::collections::HashMap::new();
    for chunk in keys.chunks(CHUNK) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let sql = format!(
            "SELECT cache_key, hit_count, unixepoch(last_accessed)
               FROM entries WHERE cache_key IN ({placeholders})"
        );
        for conn in entry_shards {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(rusqlite::params_from_iter(chunk.iter()), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                ))
            })?;
            for row in rows {
                let (key, hits, accessed) = row?;
                match stats.entry(key) {
                    std::collections::hash_map::Entry::Vacant(slot) => {
                        slot.insert((hits, accessed));
                    }
                    std::collections::hash_map::Entry::Occupied(mut slot) => {
                        let (total_hits, last_accessed) = slot.get_mut();
                        *total_hits = total_hits.saturating_add(hits);
                        *last_accessed = (*last_accessed).max(accessed);
                    }
                }
            }
        }
    }
    Ok(stats)
}

#[cfg(test)]
mod tests;
