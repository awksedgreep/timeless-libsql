use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RangeSource {
    Auto,
    Raw,
    Rollup(i64),
}

impl RangeSource {
    pub(super) fn parse(source: Option<&str>, resolution: Option<&str>) -> Result<Self, String> {
        let resolution = resolution
            .map(|value| {
                value
                    .parse::<i64>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| {
                        "rollup_resolution must be a positive whole number of seconds".to_string()
                    })
            })
            .transpose()?;
        match (source.unwrap_or("auto"), resolution) {
            ("auto", None) => Ok(Self::Auto),
            ("raw", None) => Ok(Self::Raw),
            ("rollup" | "auto", Some(resolution)) => Ok(Self::Rollup(resolution)),
            ("rollup", None) => {
                Err("range_source=rollup requires rollup_resolution in seconds".into())
            }
            ("raw", Some(_)) => Err("range_source=raw cannot specify a rollup_resolution".into()),
            (other, _) => Err(format!(
                "unsupported range_source {other:?}; expected auto, raw, or rollup"
            )),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum NativeRequest {
    Latest {
        metric: String,
        filter: FilterPlan,
        stop: i64,
    },
    Export {
        metric: Option<String>,
        filter: FilterPlan,
        selectors: Vec<Selector>,
        start: i64,
        stop: i64,
    },
    Range {
        metric: String,
        filter: FilterPlan,
        start: i64,
        stop: i64,
        step: i64,
        step_explicit: bool,
        aggregate: Aggregate,
        source: RangeSource,
    },
    Labels {
        selectors: Vec<Selector>,
        window: Option<(i64, i64)>,
        limit: Option<usize>,
    },
    LabelValues {
        name: String,
        metric: Option<String>,
        selectors: Vec<Selector>,
        window: Option<(i64, i64)>,
        limit: Option<usize>,
    },
    Series {
        metric: Option<String>,
        selectors: Vec<Selector>,
        window: Option<(i64, i64)>,
        after_series_id: Option<i64>,
    },
}

impl NativeRequest {
    pub(super) fn kind(&self) -> ReadKind {
        match self {
            Self::Latest { .. } => ReadKind::Latest,
            Self::Export { .. } => ReadKind::Export,
            Self::Range { .. } => ReadKind::Range,
            _ => ReadKind::Discovery,
        }
    }

    pub(super) fn validate(&self, limits: PromQueryLimits) -> Result<(), String> {
        if let Self::Range {
            start,
            stop,
            step,
            step_explicit,
            ..
        } = self
        {
            let count = grid_points(*start, *stop, *step)?;
            if *step_explicit && count > limits.max_points_per_series as u128 {
                return Err(format!(
                    "query exceeded the maximum of {} points per series; increase step",
                    limits.max_points_per_series
                ));
            }
        }
        Ok(())
    }
}

fn grid_points(start: i64, stop: i64, step: i64) -> Result<u128, String> {
    if step <= 0 {
        return Err("step must be positive".into());
    }
    Ok(if stop < start {
        0
    } else {
        ((i128::from(stop) - i128::from(start)) / i128::from(step) + 1) as u128
    })
}

fn inferred_step(
    start: i64,
    stop: i64,
    series: usize,
    limits: PromQueryLimits,
) -> Result<i64, String> {
    if stop < start {
        return Ok(60);
    }
    let target = 1_000_usize
        .min(limits.max_points_per_series)
        .min(limits.max_result_points / series.max(1))
        .max(1) as i128;
    let span = i128::from(stop) - i128::from(start) + 1;
    let infer = |points: i128| {
        i64::try_from((span + points - 1) / points)
            .map(|step| step.max(60))
            .map_err(|_| "query range is too wide to infer a whole-second step".to_string())
    };
    let step = infer(target)?;
    // An inferred grid is epoch-aligned (see range_origin), so its first
    // bucket can begin before `start` and add one point. When that pushes
    // the grid past the target, one point fewer per step always fits.
    let fits = |step: i64| -> Result<bool, String> {
        Ok(grid_points(range_origin(start, step, false)?, stop, step)? <= target as u128)
    };
    if fits(step)? {
        return Ok(step);
    }
    if target > 1 {
        return infer(target - 1);
    }
    // One point: widen until one aligned bucket holds the whole window.
    let mut step = step;
    while !fits(step)? {
        step = step
            .checked_mul(2)
            .ok_or_else(|| "query range is too wide to infer a whole-second step".to_string())?;
    }
    Ok(step)
}

/// The origin of a range query's output grid. An explicit step is the
/// caller's grid, anchored to the request's start. An inferred step is the
/// server's choice, so it is anchored to the epoch: every tier's effective
/// step is a multiple of its resolution, which makes each epoch-aligned
/// rollup bucket nest inside exactly one output bucket. Anchoring an inferred
/// grid to an unaligned start would split rollup buckets across output
/// buckets, and the raw path uses the same origin so both agree.
fn range_origin(start: i64, step: i64, step_explicit: bool) -> Result<i64, String> {
    if step_explicit {
        return Ok(start);
    }
    let width = i128::from(step);
    i64::try_from(i128::from(start).div_euclid(width) * width)
        .map_err(|_| "query range bucket timestamp overflows".to_string())
}

#[derive(Clone, Debug)]
struct TierChoice {
    resolution: i64,
    effective_step: i64,
    plan: TierPlan,
}

#[derive(Clone, Copy, Default)]
struct BucketStats {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    last_ts: i64,
    last: f64,
}

impl BucketStats {
    fn add(&mut self, other: Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other;
            return;
        }
        self.count = self.count.saturating_add(other.count);
        self.sum += other.sum;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        if other.last_ts > self.last_ts {
            self.last_ts = other.last_ts;
            self.last = other.last;
        }
    }

    fn sample(ts: i64, value: f64) -> Self {
        Self {
            count: 1,
            sum: value,
            min: value,
            max: value,
            last_ts: ts,
            last: value,
        }
    }

    fn value(self, aggregate: Aggregate) -> BucketValue {
        match aggregate {
            Aggregate::Count => BucketValue::Integer(self.count as i64),
            Aggregate::Avg => BucketValue::Real(self.sum / self.count as f64),
            Aggregate::Sum => BucketValue::Real(self.sum),
            Aggregate::Min => BucketValue::Real(self.min),
            Aggregate::Max => BucketValue::Real(self.max),
            Aggregate::Last => BucketValue::Real(self.last),
            Aggregate::First | Aggregate::Rate => unreachable!("raw-only aggregates"),
        }
    }
}

fn decode_rollup_batch(bytes: &[u8]) -> Result<Vec<(i64, BucketStats)>, String> {
    if bytes.len() < 8 || &bytes[..4] != b"TRB1" {
        return Err("invalid rollup batch header".into());
    }
    let count = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    if bytes.len() != 8usize.saturating_add(count.saturating_mul(64)) {
        return Err("invalid rollup batch length".into());
    }
    let i64_col = |column: usize, row: usize| -> i64 {
        let offset = 8 + (column * count + row) * 8;
        i64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
    };
    let u64_col = |column: usize, row: usize| -> u64 { i64_col(column, row) as u64 };
    let f64_col = |column: usize, row: usize| -> f64 { f64::from_bits(u64_col(column, row)) };
    Ok((0..count)
        .map(|row| {
            (
                i64_col(0, row),
                BucketStats {
                    count: u64_col(1, row),
                    sum: f64_col(3, row),
                    min: f64_col(4, row),
                    max: f64_col(5, row),
                    last_ts: i64_col(6, row),
                    last: f64_col(7, row),
                },
            )
        })
        .collect())
}

fn effective_step(step: i64, resolution: i64) -> Result<i64, String> {
    let width = step.max(resolution);
    let multiples = width / resolution + i64::from(width % resolution != 0);
    multiples
        .checked_mul(resolution)
        .ok_or_else(|| "effective range resolution overflows".to_string())
}

fn tier_output_timestamp(ts: i64, origin: i64, step: i64) -> Result<i64, String> {
    let origin = i128::from(origin);
    let width = i128::from(step);
    let offset = (i128::from(ts) - origin).div_euclid(width) * width;
    i64::try_from(origin + offset).map_err(|_| "query range bucket timestamp overflows".to_string())
}

fn configured_tiers(context: &Context<'_>) -> Result<Vec<i64>, String> {
    // Without the plan a tier cannot be told stale, so it is not read.
    if !context.features.rollup_batches || !context.features.rollup_plan {
        return Ok(Vec::new());
    }
    let spec: Option<String> = context
        .conn
        .query_row(
            "SELECT value FROM timeless_stats(?1) WHERE key='rollup_tiers'",
            [context.features.table.name()],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| format!("read configured rollup tiers: {error}"))?
        .flatten();
    spec.unwrap_or_default()
        .split(',')
        .filter(|part| !part.trim().is_empty())
        .map(|part| {
            part.split_once(':')
                .and_then(|(resolution, _)| resolution.parse::<i64>().ok())
                .filter(|resolution| *resolution > 0)
                .ok_or_else(|| format!("invalid configured rollup tier {part:?}"))
        })
        .collect()
}

/// What `timeless_rollup_plan` says one tier's stored rollups hold for the
/// selected series over a window.
#[derive(Clone, Debug, Default)]
struct TierPlan {
    /// Buckets in the overlapping rollup chunks: an estimate of what the
    /// batch read decodes, for choosing a tier.
    candidate_buckets: usize,
    /// A late raw write overlapping the window made some series' stored
    /// aggregates stale.
    late: bool,
    /// Each series' rollup coverage: within it, a bucket without a stored
    /// aggregate held no sample when it was rolled up.
    coverage: HashMap<i64, (i64, i64)>,
}

fn rollup_plan(
    context: &Context<'_>,
    metric: &str,
    filter: &FilterPlan,
    catalog: &[SeriesMeta],
    resolution: i64,
    start: i64,
    stop: i64,
) -> Result<TierPlan, String> {
    let selected: HashSet<i64> = catalog.iter().map(|series| series.id).collect();
    let mut statement = context
        .conn
        .prepare_cached(&format!(
            "SELECT series_id,buckets,covered_from,covered_to,late \
             FROM timeless_rollup_plan('{}',?1,?2,?3,?4,?5)",
            context.features.table.name()
        ))
        .map_err(|error| format!("prepare rollup plan: {error}"))?;
    let rows = statement
        .query_map(
            params![metric, filter.pushdown_json, resolution, start, stop],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)? != 0,
                ))
            },
        )
        .map_err(|error| format!("query rollup plan: {error}"))?;
    let mut plan = TierPlan::default();
    for row in rows {
        context.check()?;
        let (id, buckets, covered_from, covered_to, late) =
            row.map_err(|error| format!("read rollup plan: {error}"))?;
        if !selected.contains(&id) {
            continue;
        }
        plan.candidate_buckets = plan
            .candidate_buckets
            .saturating_add(usize::try_from(buckets).unwrap_or(usize::MAX));
        plan.late |= late;
        plan.coverage.insert(id, (covered_from, covered_to));
    }
    Ok(plan)
}

#[allow(clippy::too_many_arguments)]
fn choose_tier(
    context: &Context<'_>,
    metric: &str,
    filter: &FilterPlan,
    catalog: &[SeriesMeta],
    start: i64,
    stop: i64,
    step: i64,
    step_explicit: bool,
    aggregate: Aggregate,
    source: RangeSource,
) -> Result<Option<TierChoice>, String> {
    if source == RangeSource::Raw || catalog.is_empty() || stop < start {
        return Ok(None);
    }
    if matches!(aggregate, Aggregate::First | Aggregate::Rate) {
        return match source {
            RangeSource::Rollup(_) => Err(format!(
                "aggregate={}: persisted rollups cannot reproduce this aggregate exactly; use range_source=raw",
                if aggregate == Aggregate::Rate { "rate" } else { "first" }
            )),
            _ => Ok(None),
        };
    }
    let tiers = configured_tiers(context)?;
    if let RangeSource::Rollup(resolution) = source {
        if !tiers.contains(&resolution) {
            return Err(format!(
                "rollup resolution {resolution}s is not configured or the extension lacks rollup planning"
            ));
        }
        if step_explicit
            && (resolution > step || step % resolution != 0 || start.rem_euclid(resolution) != 0)
        {
            return Err("requested rollup resolution cannot preserve the explicit step and start; use range_source=raw or align the request to the tier".into());
        }
    }
    let span = i128::from(stop) - i128::from(start) + 1;
    let target = 1_000_usize
        .min(context.limits.max_points_per_series)
        .min(context.limits.max_result_points / catalog.len().max(1))
        .max(1);
    let mut choices = Vec::new();
    for resolution in tiers {
        if matches!(source, RangeSource::Rollup(wanted) if wanted != resolution) {
            continue;
        }
        if step_explicit
            && (resolution > step || step % resolution != 0 || start.rem_euclid(resolution) != 0)
        {
            continue;
        }
        if source == RangeSource::Auto && resolution > step && span < i128::from(resolution) * 100 {
            continue;
        }
        let effective_step = effective_step(step, resolution)?;
        let upper_bound = grid_points(
            range_origin(start, effective_step, step_explicit)?,
            stop,
            effective_step,
        )?;
        if upper_bound > context.limits.max_points_per_series as u128
            || upper_bound.saturating_mul(catalog.len() as u128)
                > context.limits.max_result_points as u128
            || (source == RangeSource::Auto && !step_explicit && upper_bound > target as u128)
        {
            continue;
        }
        let plan = rollup_plan(context, metric, filter, catalog, resolution, start, stop)?;
        if plan.candidate_buckets == 0
            || plan.candidate_buckets > context.limits.max_storage_points
            || plan.candidate_buckets > context.limits.max_work_points
        {
            continue;
        }
        if plan.late {
            // Rollups are never re-rolled: a raw sample stored after its
            // bucket was rolled up is missing from the stored aggregate. The
            // default answers from raw instead; only an explicit request for
            // this tier is refused, since it cannot be answered as asked.
            if source == RangeSource::Auto {
                continue;
            }
            return Err("raw samples written after this tier was rolled up overlap the window, so its stored rollups are stale; request range_source=raw".into());
        }
        choices.push(TierChoice {
            resolution,
            effective_step,
            plan,
        });
    }
    choices.sort_by_key(|choice| (choice.effective_step, std::cmp::Reverse(choice.resolution)));
    let choice = choices.into_iter().next();
    if source == RangeSource::Auto {
        Ok(choice)
    } else {
        choice.map(Some).ok_or_else(|| {
            "requested rollup resolution has no eligible stored buckets within query limits"
                .to_string()
        })
    }
}

struct Body {
    bytes: Vec<u8>,
    limit: usize,
}

impl Body {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }
    fn text(&mut self, bytes: &[u8]) -> Result<(), String> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(format!(
                "query exceeded the maximum response-size limit of {} bytes",
                self.limit
            ));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
    fn json<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), String> {
        write_json_bounded(&mut self.bytes, value, self.limit)
    }
    fn comma(&mut self, index: usize) -> Result<(), String> {
        if index > 0 {
            self.text(b",")?;
        }
        Ok(())
    }
}

struct Context<'a> {
    conn: &'a Connection,
    features: QueryFeatures,
    limits: PromQueryLimits,
    cancelled: &'a AtomicBool,
}

impl Context<'_> {
    /// Catalog extrema are actual sample timestamps, so most recent-window
    /// discovery needs no payload reads. A window strictly inside a series'
    /// extent needs an exact existence probe (the extent may contain gaps).
    fn series_in_window(
        &self,
        catalog: Vec<SeriesMeta>,
        start: i64,
        stop: i64,
    ) -> Result<Vec<SeriesMeta>, String> {
        if start > stop {
            return Ok(Vec::new());
        }
        let mut overview = self
            .conn
            .prepare(&format!(
                "SELECT min_ts,max_ts,points FROM timeless_series('{}') WHERE series_id=?1",
                self.features.table.name()
            ))
            .map_err(|error| format!("prepare series window catalog: {error}"))?;
        let mut probe = None;
        let mut remaining = self.limits.max_storage_points as u64;
        let mut selected = Vec::new();
        for meta in catalog {
            self.check()?;
            let (min, max, points): (Option<i64>, Option<i64>, i64) = overview
                .query_row([meta.id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .map_err(|error| format!("read series window catalog: {error}"))?;
            let points = u64::try_from(points)
                .map_err(|_| "invalid negative series point count".to_string())?;
            let (Some(min), Some(max)) = (min, max) else {
                continue;
            };
            if max < start || min > stop {
                continue;
            }
            if min >= start || max <= stop {
                selected.push(meta);
                continue;
            }
            if !self.features.latest_work_limit {
                return Err("incompatible extension: bounded timeless_latest capability is required for historical series discovery".into());
            }
            // Conservatively reserve the series' full point count across all
            // probes. This bounds the whole request without racy cumulative
            // counter deltas or charging discarded samples to work points.
            if points > remaining {
                return Err(format!("series discovery storage point limit {} exceeded while checking historical gaps", self.limits.max_storage_points));
            }
            remaining -= points;
            if probe.is_none() {
                probe = Some(
                    self.conn
                        .prepare(&format!(
                    "SELECT 1 FROM timeless_latest('{}',?1,NULL,?2,?3,?4) WHERE series_id=?5",
                    self.features.table.name()
                ))
                        .map_err(|error| format!("prepare series window probe: {error}"))?,
                );
            }
            let exists = probe
                .as_mut()
                .unwrap()
                .query_row(
                    params![meta.metric, start, stop, points.max(1) as i64, meta.id],
                    |_| Ok(()),
                )
                .optional()
                .map_err(|error| format!("query series window probe: {error}"))?
                .is_some();
            if exists {
                selected.push(meta);
            }
        }
        Ok(selected)
    }

    fn check(&self) -> Result<(), String> {
        check_cancelled(self.cancelled)
    }
    fn result_points(&self, count: u128) -> Result<(), String> {
        if count > self.limits.max_result_points as u128 {
            return Err(format!(
                "query exceeded the maximum result-point limit of {}",
                self.limits.max_result_points
            ));
        }
        Ok(())
    }
    fn catalog(
        &self,
        metric: Option<&str>,
        filter: Option<&FilterPlan>,
        after_series_id: Option<i64>,
    ) -> Result<Vec<SeriesMeta>, String> {
        if !self.features.catalog_work_limit {
            return Err(
                "incompatible extension: bounded timeless_series catalog capability is required"
                    .into(),
            );
        }
        let mut statement = self
            .conn
            .prepare(&format!(
                "SELECT series_id,name,labels FROM timeless_series('{}',?1,?2,?3,?4)",
                self.features.table.name()
            ))
            .map_err(|error| super::catalog_error("prepare bounded catalog", error))?;
        let mut rows = statement
            .query(params![
                metric,
                filter.map(|filter| &filter.pushdown_json),
                crate::catalog_limit_sql(self.limits.max_catalog_series),
                crate::catalog_limit_sql(self.limits.max_catalog_bytes)
            ])
            .map_err(|error| super::catalog_error("query bounded catalog", error))?;
        let mut catalog = Vec::new();
        let mut bytes = 0_usize;
        while let Some(row) = rows
            .next()
            .map_err(|error| super::catalog_error("read bounded catalog", error))?
        {
            self.check()?;
            // Borrow TEXT before allocating or decoding escaped label JSON.
            let metric = row
                .get_ref(1)
                .and_then(|v| v.as_str().map_err(Into::into))
                .map_err(|error| format!("read catalog metric: {error}"))?;
            let labels = row
                .get_ref(2)
                .and_then(|v| v.as_str().map_err(Into::into))
                .map_err(|error| format!("read catalog labels: {error}"))?;
            bytes = bytes
                .checked_add(metric.len())
                .and_then(|n| n.checked_add(labels.len()))
                .ok_or_else(|| "catalog byte accounting overflow".to_string())?;
            if self.limits.max_catalog_bytes != 0 && bytes > self.limits.max_catalog_bytes {
                return Err(format!(
                    "query exceeded the maximum catalog-size limit of {} bytes; \
                     raise TIMELESS_METRICS_PROMQL_MAX_CATALOG_BYTES (0 disables the \
                     ceiling), or narrow the metric selector",
                    self.limits.max_catalog_bytes
                ));
            }
            let id: i64 = row
                .get(0)
                .map_err(|error| format!("read catalog id: {error}"))?;
            // Narrow before collecting: keyset pagination must not materialize
            // the rows it skips, so peak memory stays O(page) (#78).
            if after_series_id.is_some_and(|after| id <= after) {
                continue;
            }
            let decoded = decode_labels(labels)?;
            if filter.is_none_or(|filter| filter.matches(&decoded)) {
                catalog.push(SeriesMeta {
                    id,
                    metric: metric.to_owned(),
                    labels_json: labels.to_owned(),
                    labels: decoded,
                });
            }
        }
        catalog.sort_by(|a, b| {
            (&a.metric, &a.labels_json, a.id).cmp(&(&b.metric, &b.labels_json, b.id))
        });
        Ok(catalog)
    }

    fn selected(
        &self,
        metric: Option<&str>,
        selectors: &[Selector],
        after_series_id: Option<i64>,
    ) -> Result<Vec<SeriesMeta>, String> {
        if selectors.is_empty() {
            return self.catalog(metric, None, after_series_id);
        }
        let (metric, filter) = if let [selector] = selectors {
            match &selector.metric {
                MetricSelection::Exact(metric) => (Some(metric.as_str()), Some(&selector.filter)),
                _ => (None, None),
            }
        } else {
            (None, None)
        };
        // Multiple selectors inspect one shared catalog, so repeated selectors
        // cannot multiply the per-request work allowance.
        let catalog = self.catalog(metric, filter, after_series_id)?;
        let mut selected = Vec::new();
        let mut evaluations = 0_usize;
        for meta in catalog {
            for selector in selectors {
                self.check()?;
                if evaluations == self.limits.max_work_points {
                    return Err(format!(
                        "query exceeded the maximum selector-work limit of {}",
                        self.limits.max_work_points
                    ));
                }
                evaluations += 1;
                let metric = match &selector.metric {
                    MetricSelection::Exact(name) => name == &meta.metric,
                    MetricSelection::Regex(regex) => regex.is_match(&meta.metric),
                    MetricSelection::Matchers(matchers) => matchers
                        .iter()
                        .all(|matcher| matcher.matches_value(&meta.metric)),
                    MetricSelection::All => true,
                };
                if metric && selector.filter.matches(&meta.labels) {
                    selected.push(meta);
                    break;
                }
            }
        }
        Ok(selected)
    }

    /// Stream the selected catalog through `visit` without collecting it.
    /// Discovery routes that only accumulate distinct names or values use this
    /// so a high-cardinality store never builds a `Vec<SeriesMeta>`. Matches
    /// [`Self::selected`]; rows are visited in the extension's
    /// `(metric_name, series_id)` order.
    fn for_each_selected(
        &self,
        metric: Option<&str>,
        selectors: &[Selector],
        mut visit: impl FnMut(SeriesMeta) -> Result<(), String>,
    ) -> Result<usize, String> {
        if !self.features.catalog_work_limit {
            return Err(
                "incompatible extension: bounded timeless_series catalog capability is required"
                    .into(),
            );
        }
        let (read_metric, read_filter) = if selectors.is_empty() {
            (metric, None)
        } else if let [selector] = selectors {
            match &selector.metric {
                MetricSelection::Exact(exact) => (Some(exact.as_str()), Some(&selector.filter)),
                _ => (None, None),
            }
        } else {
            (None, None)
        };
        let mut statement = self
            .conn
            .prepare(&format!(
                "SELECT series_id,name,labels FROM timeless_series('{}',?1,?2,?3,?4)",
                self.features.table.name()
            ))
            .map_err(|error| super::catalog_error("prepare bounded catalog", error))?;
        let mut rows = statement
            .query(params![
                read_metric,
                read_filter.map(|filter| &filter.pushdown_json),
                crate::catalog_limit_sql(self.limits.max_catalog_series),
                crate::catalog_limit_sql(self.limits.max_catalog_bytes)
            ])
            .map_err(|error| super::catalog_error("query bounded catalog", error))?;
        let mut bytes = 0_usize;
        let mut evaluations = 0_usize;
        let mut emitted = 0_usize;
        while let Some(row) = rows
            .next()
            .map_err(|error| super::catalog_error("read bounded catalog", error))?
        {
            self.check()?;
            let metric_name = row
                .get_ref(1)
                .and_then(|value| value.as_str().map_err(Into::into))
                .map_err(|error| format!("read catalog metric: {error}"))?;
            let labels_json = row
                .get_ref(2)
                .and_then(|value| value.as_str().map_err(Into::into))
                .map_err(|error| format!("read catalog labels: {error}"))?;
            bytes = bytes
                .checked_add(metric_name.len())
                .and_then(|total| total.checked_add(labels_json.len()))
                .ok_or_else(|| "catalog byte accounting overflow".to_string())?;
            if self.limits.max_catalog_bytes != 0 && bytes > self.limits.max_catalog_bytes {
                return Err(format!(
                    "query exceeded the maximum catalog-size limit of {} bytes; \
                     raise TIMELESS_METRICS_PROMQL_MAX_CATALOG_BYTES (0 disables the \
                     ceiling), or narrow the metric selector",
                    self.limits.max_catalog_bytes
                ));
            }
            let labels = decode_labels(labels_json)?;
            let matched = if selectors.is_empty() {
                read_filter.is_none_or(|filter| filter.matches(&labels))
            } else {
                let mut hit = false;
                for selector in selectors {
                    if evaluations == self.limits.max_work_points {
                        return Err(format!(
                            "query exceeded the maximum selector-work limit of {}",
                            self.limits.max_work_points
                        ));
                    }
                    evaluations += 1;
                    let metric_matches = match &selector.metric {
                        MetricSelection::Exact(name) => name == metric_name,
                        MetricSelection::Regex(regex) => regex.is_match(metric_name),
                        MetricSelection::Matchers(matchers) => matchers
                            .iter()
                            .all(|matcher| matcher.matches_value(metric_name)),
                        MetricSelection::All => true,
                    };
                    if metric_matches && selector.filter.matches(&labels) {
                        hit = true;
                        break;
                    }
                }
                hit
            };
            if matched {
                visit(SeriesMeta {
                    id: row
                        .get(0)
                        .map_err(|error| format!("read catalog id: {error}"))?,
                    metric: metric_name.to_owned(),
                    labels_json: labels_json.to_owned(),
                    labels,
                })?;
                emitted += 1;
            }
        }
        Ok(emitted)
    }

    fn output(
        &self,
        body: Body,
        series: usize,
        points: usize,
        rows: usize,
        frame_bytes: usize,
    ) -> Result<ReadOutput, String> {
        self.result_points(rows as u128)?;
        Ok(ReadOutput {
            sum_profile: InstantSumProfile::default(),
            body: body.bytes,
            frame_bytes,
            series: series as u64,
            points: points as u64,
            intermediate_points: 0,
            rows: rows as u64,
        })
    }

    /// Selector-less discovery from the extension's label index: the
    /// distinct names or values, without streaming the series catalog.
    fn label_index_rows(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
    ) -> Result<BTreeSet<String>, String> {
        let mut statement = self
            .conn
            .prepare(sql)
            .map_err(|error| super::catalog_error("prepare label discovery", error))?;
        let rows = statement
            .query_map(params, |row| row.get::<_, String>(0))
            .map_err(|error| super::catalog_error("read label discovery", error))?;
        let mut values = BTreeSet::new();
        for row in rows {
            self.check()?;
            values
                .insert(row.map_err(|error| super::catalog_error("read label discovery", error))?);
            self.result_points(values.len() as u128)?;
        }
        Ok(values)
    }

    fn strings(&self, values: BTreeSet<String>, series: usize) -> Result<ReadOutput, String> {
        self.result_points(values.len() as u128)?;
        let mut body = Body::new(self.limits.max_response_bytes);
        body.text(br#"{"status":"success","data":["#)?;
        for (index, value) in values.iter().enumerate() {
            self.check()?;
            body.comma(index)?;
            body.json(value)?;
        }
        body.text(b"]}")?;
        self.output(body, series, 0, values.len(), 0)
    }
}

/// The first `limit` of `values`, in order.
fn limited(values: BTreeSet<String>, limit: Option<usize>) -> BTreeSet<String> {
    match limit {
        Some(limit) if values.len() > limit => values.into_iter().take(limit).collect(),
        _ => values,
    }
}

pub(super) fn execute(
    conn: &Connection,
    features: QueryFeatures,
    request: NativeRequest,
    limits: PromQueryLimits,
    cancelled: &AtomicBool,
) -> Result<ReadOutput, String> {
    request.validate(limits)?;
    let context = Context {
        conn,
        features,
        limits,
        cancelled,
    };
    match request {
        NativeRequest::Latest {
            metric,
            filter,
            stop,
        } => latest(&context, &metric, &filter, stop),
        NativeRequest::Export {
            metric,
            filter,
            selectors,
            start,
            stop,
        } => export(
            &context,
            metric.as_deref(),
            &filter,
            &selectors,
            start,
            stop,
        ),
        NativeRequest::Range {
            metric,
            filter,
            start,
            stop,
            step,
            step_explicit,
            aggregate,
            source,
        } => range(
            &context,
            &metric,
            &filter,
            start,
            stop,
            step,
            step_explicit,
            aggregate,
            source,
        ),
        NativeRequest::Labels {
            selectors,
            window: None,
            limit,
        } if selectors.is_empty() && context.features.label_index => {
            let names = context.label_index_rows(
                &format!(
                    "SELECT name FROM timeless_label_names('{}')",
                    context.features.table.name()
                ),
                rusqlite::params![],
            )?;
            context.strings(limited(names, limit), 0)
        }
        NativeRequest::Labels {
            selectors,
            window: Some((start, stop)),
            limit,
        } => {
            let catalog = context.selected(None, &selectors, None)?;
            let catalog = context.series_in_window(catalog, start, stop)?;
            let mut names = BTreeSet::new();
            if !catalog.is_empty() {
                names.insert("__name__".to_string());
            }
            for meta in &catalog {
                for name in meta.labels.keys() {
                    names.insert(name.clone());
                    context.result_points(names.len() as u128)?;
                }
            }
            context.strings(limited(names, limit), catalog.len())
        }
        NativeRequest::Labels {
            selectors,
            window: None,
            limit,
        } => {
            let mut names = BTreeSet::from(["__name__".to_string()]);
            let count = context.for_each_selected(None, &selectors, |meta| {
                for name in meta.labels.keys() {
                    names.insert(name.clone());
                    context.result_points(names.len() as u128)?;
                }
                Ok(())
            })?;
            context.strings(limited(names, limit), count)
        }
        NativeRequest::LabelValues {
            name,
            metric,
            selectors,
            window: None,
            limit,
        } if selectors.is_empty() && context.features.label_index => {
            let values = context.label_index_rows(
                &format!(
                    "SELECT value FROM timeless_label_values('{}', ?1, ?2)",
                    context.features.table.name()
                ),
                rusqlite::params![metric, name],
            )?;
            context.strings(limited(values, limit), 0)
        }
        NativeRequest::LabelValues {
            name,
            metric,
            selectors,
            window: Some((start, stop)),
            limit,
        } => {
            let catalog = context.selected(metric.as_deref(), &selectors, None)?;
            let catalog = context.series_in_window(catalog, start, stop)?;
            let mut values = BTreeSet::new();
            for meta in &catalog {
                if let Some(value) = if name == "__name__" {
                    Some(&meta.metric)
                } else {
                    meta.labels.get(&name)
                } {
                    values.insert(value.clone());
                    context.result_points(values.len() as u128)?;
                }
            }
            context.strings(limited(values, limit), catalog.len())
        }
        NativeRequest::LabelValues {
            name,
            metric,
            selectors,
            window: None,
            limit,
        } => {
            let mut values = BTreeSet::new();
            let count = context.for_each_selected(metric.as_deref(), &selectors, |meta| {
                if let Some(value) = if name == "__name__" {
                    Some(&meta.metric)
                } else {
                    meta.labels.get(&name)
                } {
                    values.insert(value.clone());
                    context.result_points(values.len() as u128)?;
                }
                Ok(())
            })?;
            context.strings(
                limited(values, limit),
                if selectors.is_empty() { 0 } else { count },
            )
        }
        NativeRequest::Series {
            metric,
            selectors,
            window,
            after_series_id,
        } => {
            let mut catalog = context.selected(metric.as_deref(), &selectors, after_series_id)?;
            if let Some((start, stop)) = window {
                catalog = context.series_in_window(catalog, start, stop)?;
            }
            context.result_points(catalog.len() as u128)?;
            let mut body = Body::new(limits.max_response_bytes);
            body.text(br#"{"status":"success","data":["#)?;
            for (index, meta) in catalog.iter().enumerate() {
                context.check()?;
                body.comma(index)?;
                if selectors.is_empty() {
                    body.text(br#"{"labels":"#)?;
                    body.text(meta.labels_json.as_bytes())?;
                    body.text(b"}")?;
                } else {
                    let mut labels = meta.labels.clone();
                    labels.insert("__name__".into(), meta.metric.clone());
                    body.json(&labels)?;
                }
            }
            body.text(b"]}")?;
            context.output(body, catalog.len(), 0, catalog.len(), 0)
        }
    }
}

fn latest(
    context: &Context<'_>,
    metric: &str,
    filter: &FilterPlan,
    stop: i64,
) -> Result<ReadOutput, String> {
    let catalog = context.catalog(Some(metric), Some(filter), None)?;
    if !context.features.latest_frame || !context.features.latest_frame_work_limit {
        return Err(
            "incompatible extension: bounded timeless_latest_frame capability is required".into(),
        );
    }
    let frame: Option<Vec<u8>> = context
        .conn
        .query_row(
            &format!(
                "SELECT frame FROM timeless_latest_frame('{}',?1,?2,0,?3,?4)",
                context.features.table.name()
            ),
            params![
                metric,
                filter.pushdown_json,
                stop,
                context.limits.max_storage_points as i64
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| format!("query bounded latest frame: {error}"))?;
    let frame_bytes = frame.as_ref().map_or(0, Vec::len);
    let mut rows = frame
        .map(|frame| decode_latest_frame(&frame))
        .transpose()?
        .unwrap_or_default();
    let by_id: HashMap<_, _> = catalog.iter().map(|meta| (meta.id, meta)).collect();
    rows.retain(|row| by_id.contains_key(&row.id));
    context.result_points(rows.len() as u128)?;
    rows.sort_by(|a, b| (&by_id[&a.id].labels_json, a.id).cmp(&(&by_id[&b.id].labels_json, b.id)));
    let mut body = Body::new(context.limits.max_response_bytes);
    if rows.len() != 1 {
        body.text(br#"{"data":["#)?;
    }
    for (index, row) in rows.iter().enumerate() {
        context.check()?;
        body.comma(index)?;
        body.json(&json!({ "labels": by_id[&row.id].labels, "timestamp": row.timestamp, "value": row.value }))?;
    }
    if rows.len() != 1 {
        body.text(b"]}")?;
    }
    context.output(body, rows.len(), rows.len(), rows.len(), frame_bytes)
}

/// Export raw samples as VictoriaMetrics JSON lines. `metric=` reads one
/// metric; `match[]` selectors (the Prometheus and VictoriaMetrics form) are
/// resolved against the bounded catalog first and read one metric at a time,
/// every selected series once however many selectors match it. Label
/// parameters narrow either form.
fn export(
    context: &Context<'_>,
    metric: Option<&str>,
    filter: &FilterPlan,
    selectors: &[Selector],
    start: i64,
    stop: i64,
) -> Result<ReadOutput, String> {
    let groups: Vec<(String, &FilterPlan, Vec<SeriesMeta>)> = if selectors.is_empty() {
        let metric = metric.ok_or_else(|| "missing required parameter: metric".to_string())?;
        vec![(
            metric.to_owned(),
            filter,
            context.catalog(Some(metric), Some(filter), None)?,
        )]
    } else {
        let mut by_metric: BTreeMap<String, Vec<SeriesMeta>> = BTreeMap::new();
        for meta in context.selected(None, selectors, None)? {
            if metric.is_some_and(|metric| metric != meta.metric) || !filter.matches(&meta.labels) {
                continue;
            }
            by_metric.entry(meta.metric.clone()).or_default().push(meta);
        }
        // One selector's own matchers narrow each read; with several, only
        // what they all share (the label parameters) can be pushed down.
        let pushdown = match selectors {
            [selector] => &selector.filter,
            _ => filter,
        };
        by_metric
            .into_iter()
            .map(|(metric, metas)| (metric, pushdown, metas))
            .collect()
    };
    let mut body = Body::new(context.limits.max_response_bytes);
    let mut points = 0;
    let mut emitted = 0;
    let mut frame_bytes = 0;
    for (metric, pushdown, catalog) in groups {
        // The storage-point allowance is the request's, not each metric's.
        let remaining = context.limits.max_storage_points.saturating_sub(points);
        let raw = raw_query(
            context.conn,
            context.features,
            &metric,
            pushdown,
            start,
            stop,
            Some(remaining),
        )?;
        frame_bytes += raw.frame_bytes;
        let by_id: HashMap<_, _> = raw
            .series
            .iter()
            .map(|series| (series.id, series))
            .collect();
        for meta in &catalog {
            context.check()?;
            let Some(series) = by_id.get(&meta.id) else {
                continue;
            };
            points += series.len();
            context.result_points(points as u128)?;
            if emitted > 0 {
                body.text(b"\n")?;
            }
            body.text(br#"{"metric":"#)?;
            let mut labels = meta.labels.clone();
            labels.insert("__name__".into(), metric.clone());
            body.json(&labels)?;
            body.text(br#","timestamps":["#)?;
            for index in 0..series.len() {
                context.check()?;
                body.comma(index)?;
                body.json(&(i128::from(series.timestamp(raw.frame.as_deref(), index)?) * 1_000))?;
            }
            body.text(br#"],"values":["#)?;
            for index in 0..series.len() {
                context.check()?;
                body.comma(index)?;
                // JSON has no non-finite numbers: NaN is `null` and the
                // infinities are strings, which import reads back (#198).
                match series.value(raw.frame.as_deref(), index)? {
                    value if value.is_finite() => body.json(&value)?,
                    value if value.is_nan() => body.text(b"null")?,
                    value if value > 0.0 => body.text(br#""Infinity""#)?,
                    _ => body.text(br#""-Infinity""#)?,
                }
            }
            body.text(b"]}")?;
            emitted += 1;
        }
    }
    context.output(body, emitted, points, points, frame_bytes)
}

#[allow(clippy::too_many_arguments)]
fn range(
    context: &Context<'_>,
    metric: &str,
    filter: &FilterPlan,
    start: i64,
    stop: i64,
    step: i64,
    step_explicit: bool,
    aggregate: Aggregate,
    source: RangeSource,
) -> Result<ReadOutput, String> {
    let catalog = context.catalog(Some(metric), Some(filter), None)?;
    let step = if step_explicit {
        step
    } else {
        inferred_step(start, stop, catalog.len(), context.limits)?
    };
    let tier = choose_tier(
        context,
        metric,
        filter,
        &catalog,
        start,
        stop,
        step,
        step_explicit,
        aggregate,
        source,
    )?;
    if let Some(tier) = tier {
        if let Some(output) = range_tiered(
            context,
            metric,
            filter,
            &catalog,
            start,
            stop,
            aggregate,
            tier,
            step_explicit,
            source,
        )? {
            return Ok(output);
        }
    }
    let origin = range_origin(start, step, step_explicit)?;
    let count = grid_points(origin, stop, step)?;
    if count > context.limits.max_points_per_series as u128 {
        return Err(format!("query exceeded the maximum of {} points per series; configure a suitable rollup tier or increase step", context.limits.max_points_per_series));
    }
    let span = i128::from(stop) - i128::from(start) + 1;
    let use_window = context.features.window_batches
        && context.features.window_batch_work_limit
        && aggregate.native_name().is_some()
        && span > 0
        && span % i128::from(step) == 0
        && origin == start;
    let mut body = Body::new(context.limits.max_response_bytes);
    body.text(br#"{"metric":"#)?;
    body.json(metric)?;
    body.text(br#","series":["#)?;
    let mut emitted = 0;
    let mut points = 0;
    let mut frame_bytes = 0;
    if use_window {
        let window_start = start
            .checked_add(step - 1)
            .ok_or_else(|| "range window start overflow".to_string())?;
        let mut statement = context.conn.prepare(&format!(
            "SELECT labels,buckets FROM timeless_window_batches('{}',?1,?2,?3,?4,?5,?5,?6,NULL,?7) ORDER BY labels,series_id", context.features.table.name()
        )).map_err(|error| format!("prepare bounded window batches: {error}"))?;
        let rows = statement
            .query_map(
                params![
                    metric,
                    filter.pushdown_json,
                    window_start,
                    stop,
                    step,
                    aggregate.native_name().unwrap(),
                    context.limits.max_storage_points as i64
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
            .map_err(|error| format!("query bounded window batches: {error}"))?;
        for row in rows {
            context.check()?;
            let (labels, buckets) =
                row.map_err(|error| format!("read bounded window batch: {error}"))?;
            if !filter.matches(&decode_labels(&labels)?) {
                continue;
            }
            let decoded = decode_window_batch(&buckets)?;
            points += decoded.len();
            context.result_points(points as u128)?;
            body.comma(emitted)?;
            body.text(br#"{"labels":"#)?;
            body.text(labels.as_bytes())?;
            body.text(br#","data":["#)?;
            for index in 0..decoded.len() {
                context.check()?;
                body.comma(index)?;
                body.text(b"[")?;
                body.json(&decoded.timestamp(index).saturating_sub(step - 1))?;
                body.text(b",")?;
                if aggregate == Aggregate::Count {
                    body.json(&decoded.value(index).map(|v| v as i64))?;
                } else {
                    body.json(&decoded.value(index))?;
                }
                body.text(b"]")?;
            }
            body.text(b"]}")?;
            emitted += 1;
            frame_bytes += buckets.len();
        }
    } else {
        let raw = raw_query(
            context.conn,
            context.features,
            metric,
            filter,
            start,
            stop,
            Some(context.limits.max_storage_points),
        )?;
        frame_bytes = raw.frame_bytes;
        let by_id: HashMap<_, _> = raw
            .series
            .iter()
            .map(|series| (series.id, series))
            .collect();
        for meta in &catalog {
            context.check()?;
            let Some(series) = by_id.get(&meta.id) else {
                continue;
            };
            let buckets = aggregate_raw(series, raw.frame.as_deref(), origin, step, aggregate)?;
            points += buckets.len();
            context.result_points(points as u128)?;
            body.comma(emitted)?;
            body.text(br#"{"labels":"#)?;
            body.text(meta.labels_json.as_bytes())?;
            body.text(br#","data":["#)?;
            for (index, (timestamp, value)) in buckets.iter().enumerate() {
                context.check()?;
                body.comma(index)?;
                body.text(b"[")?;
                body.json(timestamp)?;
                body.text(b",")?;
                match value {
                    BucketValue::Integer(value) => body.json(value)?,
                    BucketValue::Real(value) => body.json(value)?,
                }
                body.text(b"]")?;
            }
            body.text(b"]}")?;
            emitted += 1;
        }
    }
    if !step_explicit {
        body.text(br#"],"source":"raw","effective_step":"#)?;
        body.json(&step)?;
        body.text(b"}")?;
    } else {
        body.text(b"]}")?;
    }
    context.output(body, emitted, points, points, frame_bytes)
}

/// The first and last timestamp of the whole `resolution` buckets inside
/// `[start, stop]`, if there is one: rollup buckets are epoch-aligned, and
/// only those wholly inside the window are read from the tier.
fn whole_buckets(start: i64, stop: i64, resolution: i64) -> Option<(i64, i64)> {
    let width = i128::from(resolution);
    let start = i128::from(start);
    let first = start.div_euclid(width) * width
        + if start.rem_euclid(width) == 0 {
            0
        } else {
            width
        };
    let last = (i128::from(stop) + 1).div_euclid(width) * width - 1;
    if first > last {
        return None;
    }
    Some((i64::try_from(first).ok()?, i64::try_from(last).ok()?))
}

/// Answer a range from a stored rollup tier, with raw samples where the
/// tier holds nothing yet: before a series' rollups begin and after they
/// end (the live tail). Within a series' rollup coverage a bucket without
/// a stored aggregate held no sample when it was rolled up, and a raw
/// sample stored there since would have marked the tier stale, which
/// `choose_tier` already ruled out; so the raw reads are those edges only,
/// one query for each distinct window shared by many series.
///
/// `Ok(None)` when the stored buckets cannot be used as they are and the
/// caller asked for no tier in particular: the range is then answered from
/// raw samples.
#[allow(clippy::too_many_arguments)]
fn range_tiered(
    context: &Context<'_>,
    metric: &str,
    filter: &FilterPlan,
    catalog: &[SeriesMeta],
    start: i64,
    stop: i64,
    aggregate: Aggregate,
    tier: TierChoice,
    step_explicit: bool,
    source: RangeSource,
) -> Result<Option<ReadOutput>, String> {
    let origin = range_origin(start, tier.effective_step, step_explicit)?;
    let mut statement = context.conn.prepare(&format!(
        "SELECT series_id,buckets FROM timeless_rollup_batches('{}',?1,?2,?3,?4,?5) ORDER BY series_id",
        context.features.table.name()
    )).map_err(|error| format!("prepare rollup batches: {error}"))?;
    let rows = statement
        .query_map(
            params![metric, filter.pushdown_json, tier.resolution, start, stop],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .map_err(|error| format!("query rollup batches: {error}"))?;
    let index_of: HashMap<i64, usize> = catalog
        .iter()
        .enumerate()
        .map(|(index, series)| (series.id, index))
        .collect();
    let mut by_id = HashMap::<i64, Vec<(i64, BucketStats)>>::new();
    let mut frame_bytes = 0usize;
    let mut decoded_count = 0usize;
    for row in rows {
        context.check()?;
        let (id, bytes) = row.map_err(|error| format!("read rollup batch: {error}"))?;
        if !index_of.contains_key(&id) {
            continue;
        }
        frame_bytes = frame_bytes.saturating_add(bytes.len());
        let buckets = decode_rollup_batch(&bytes)?;
        decoded_count = decoded_count.saturating_add(buckets.len());
        // Each limit names itself the way read_error() matches, so an
        // over-budget rollup is a 400 client error like the raw path's.
        // The plan's bucket count chose the tier; it is read in another
        // statement and is not enforced here.
        if decoded_count > context.limits.max_storage_points {
            return Err(format!(
                "rollup batch storage point limit {} exceeded",
                context.limits.max_storage_points
            ));
        }
        if decoded_count > context.limits.max_work_points {
            return Err(format!(
                "rollup batch work point limit {} exceeded",
                context.limits.max_work_points
            ));
        }
        by_id.insert(id, buckets);
    }
    drop(statement);

    // The stored buckets of each series, and the raw windows it still needs.
    let whole = whole_buckets(start, stop, tier.resolution);
    let mut per_series: Vec<BTreeMap<i64, BucketStats>> = vec![BTreeMap::new(); catalog.len()];
    let mut windows: BTreeMap<(i64, i64), Vec<usize>> = BTreeMap::new();
    let mut rollup_buckets = 0usize;
    for (index, meta) in catalog.iter().enumerate() {
        context.check()?;
        let mut stored = by_id.remove(&meta.id).unwrap_or_default();
        stored.sort_unstable_by_key(|(ts, _)| *ts);
        let mut last_covered_end = None;
        for (ts, stats) in stored {
            let end = ts.saturating_add(tier.resolution - 1);
            if ts < start || end > stop || stats.count == 0 {
                continue;
            }
            if last_covered_end.is_some_and(|prior| ts <= prior) {
                if source == RangeSource::Auto {
                    return Ok(None);
                }
                return Err(
                    "overlapping rollup buckets require maintenance before querying".into(),
                );
            }
            last_covered_end = Some(end);
            let output_ts = tier_output_timestamp(ts, origin, tier.effective_step)?;
            per_series[index].entry(output_ts).or_default().add(stats);
            rollup_buckets += 1;
        }
        let covered = match (tier.plan.coverage.get(&meta.id), whole) {
            (Some(&(from, to)), Some((first, last))) => {
                Some((from.max(first), to.min(last))).filter(|(from, to)| from <= to)
            }
            _ => None,
        };
        match covered {
            None => windows.entry((start, stop)).or_default().push(index),
            Some((from, to)) => {
                if from > start {
                    windows.entry((start, from - 1)).or_default().push(index);
                }
                if to < stop {
                    windows.entry((to + 1, stop)).or_default().push(index);
                }
            }
        }
    }

    let budget = context
        .limits
        .max_storage_points
        .min(context.limits.max_work_points);
    let mut raw_points = 0usize;
    // Every raw point decoded, kept or not, spends the budget.
    let mut raw_decoded = 0usize;
    for ((begin, end), members) in windows {
        // A window most of the selection shares is read once with the
        // request's own filter; the few series a window belongs to alone
        // are read one at a time, so a read never decodes much that it
        // throws away.
        let shared = members.len() * 2 > catalog.len();
        let reads: Vec<(FilterPlan, Vec<usize>)> = if shared {
            vec![(filter.clone(), members)]
        } else {
            members
                .into_iter()
                .map(|index| {
                    (
                        FilterPlan {
                            matchers: Vec::new(),
                            pushdown_json: catalog[index].labels_json.clone(),
                        },
                        vec![index],
                    )
                })
                .collect()
        };
        for (read_filter, members) in reads {
            context.check()?;
            let remaining = budget.saturating_sub(decoded_count.saturating_add(raw_decoded));
            if remaining == 0 {
                return Err(format!(
                    "rollup range raw fill exceeded the work point limit {}",
                    context.limits.max_work_points
                ));
            }
            let raw = raw_query(
                context.conn,
                context.features,
                metric,
                &read_filter,
                begin,
                end,
                Some(remaining),
            )?;
            frame_bytes = frame_bytes.saturating_add(raw.frame_bytes);
            raw_decoded = raw.series.iter().fold(raw_decoded, |total, series| {
                total.saturating_add(series.len())
            });
            let wanted: HashSet<i64> = members.iter().map(|index| catalog[*index].id).collect();
            for series in &raw.series {
                if !wanted.contains(&series.id) {
                    continue;
                }
                let index = index_of[&series.id];
                for point in 0..series.len() {
                    let ts = series.timestamp(raw.frame.as_deref(), point)?;
                    let value = series.value(raw.frame.as_deref(), point)?;
                    let output_ts = tier_output_timestamp(ts, origin, tier.effective_step)?;
                    per_series[index]
                        .entry(output_ts)
                        .or_default()
                        .add(BucketStats::sample(ts, value));
                    raw_points += 1;
                }
            }
        }
    }

    let mut body = Body::new(context.limits.max_response_bytes);
    body.text(br#"{"metric":"#)?;
    body.json(metric)?;
    body.text(br#","series":["#)?;
    let mut emitted = 0usize;
    let mut points = 0usize;
    for (meta, buckets) in catalog.iter().zip(per_series) {
        context.check()?;
        if buckets.is_empty() {
            continue;
        }
        points += buckets.len();
        context.result_points(points as u128)?;
        body.comma(emitted)?;
        body.text(br#"{"labels":"#)?;
        body.text(meta.labels_json.as_bytes())?;
        body.text(br#","data":["#)?;
        for (index, (timestamp, stats)) in buckets.into_iter().enumerate() {
            context.check()?;
            body.comma(index)?;
            body.text(b"[")?;
            body.json(&timestamp)?;
            body.text(b",")?;
            match stats.value(aggregate) {
                BucketValue::Integer(value) => body.json(&value)?,
                BucketValue::Real(value) => body.json(&value)?,
            }
            body.text(b"]")?;
        }
        body.text(b"]}")?;
        emitted += 1;
    }
    body.text(br#"],"source":"#)?;
    body.json(if raw_points == 0 {
        "rollup"
    } else if rollup_buckets == 0 {
        "raw"
    } else {
        "mixed"
    })?;
    body.text(br#","resolution":"#)?;
    body.json(&tier.resolution)?;
    body.text(br#","effective_step":"#)?;
    body.json(&tier.effective_step)?;
    body.text(br#","coverage":{"rollup_buckets":"#)?;
    body.json(&rollup_buckets)?;
    body.text(br#","raw_points":"#)?;
    body.json(&raw_points)?;
    body.text(b"}}")?;
    context
        .output(body, emitted, points, points, frame_bytes)
        .map(Some)
}
