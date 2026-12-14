//! Tests for the benchmark chart generator.
//!
//! The generator lives at `examples/common/chartgen.rs` and is pulled into
//! `examples/chartgen.rs` with `#[path]`. Cargo defaults `[[example]]` targets
//! to `test = false`, so a `#[cfg(test)]` module inside the example would never
//! be compiled into a test binary. Including it here — in a real
//! integration-test target — is what makes these run.
//!
//! Deliberately **not** feature-gated. `chartgen` carries no
//! `required-features` because chart regeneration needs no backend and runs
//! under `--no-default-features`; gating this file would mean the enforcement
//! rules go untested in exactly the configuration CI uses.

#[path = "../examples/common/chartgen.rs"]
mod chartgen;

use chartgen::{Chart, ChartError, Document, Family, Mode};
use plotters::style::RGBColor;

/// The x band that can only hold y-axis tick labels: the frame's 16px left
/// margin plus the 74px `y_label_area_size` — the real plot-left in the
/// line charts. Chartgen does not export those, so this is a hand-synced
/// copy; it sits exactly at plot-left (no slack) so no plot-interior text
/// (a category label on a dense sweep) can leak into the probes filtering
/// on it.
const Y_TICK_BAND_X: f64 = 90.0;

/// The y that splits legend rows from plot-band text: legend rows anchor at
/// 74 + 16/row (so rows 1-2 stay under 90-ish), and end labels center no
/// higher than plot_top + 7 = 103. A hand-synced copy like `Y_TICK_BAND_X`;
/// honest caveat: a 3+-row legend would cross it, so probe fixtures keep
/// their legends to one or two rows (emission order — body before legend —
/// is the second line of defence, not the first).
const PLOT_BAND_MIN_Y: f64 = 100.0;

/// A minimal document that satisfies every rule, used as the base for the
/// mutations below. Written as JSON rather than built through the structs so
/// the tests exercise the real deserialisation path.
fn document(runs: &str) -> String {
    format!(
        r#"{{
          "schema_version": 6,
          "generated_at": "2026-08-31T22:10:30Z",
          "shove_version": "0.14.0",
          "rust_version": "rustc 1.91.1",
          "hardware": {{
            "label": "aarch64 (6c / 15 GB)",
            "cpu": "aarch64",
            "physical_cores": 6,
            "ram_gb": 15,
            "os": "Debian GNU/Linux 13"
          }},
          "runs": [{runs}]
        }}"#
    )
}

/// A v4 row with an explicit `handler_cost` marker.
///
/// The extra keys (tier, messages, percentiles, `setup_secs`, …) exist only
/// to mirror the harness's real output shape; chartgen does not read them.
fn scenario_with_cost(
    flow: &str,
    mode: &str,
    payload: u64,
    consumers: u32,
    throughput: f64,
    handler_cost: &str,
) -> String {
    scenario_with_window(
        flow,
        mode,
        payload,
        consumers,
        throughput,
        handler_cost,
        2.0,
    )
}

/// A v4 row with an explicit marker *and* an explicit measured window.
#[allow(clippy::too_many_arguments)]
fn scenario_with_window(
    flow: &str,
    mode: &str,
    payload: u64,
    consumers: u32,
    throughput: f64,
    handler_cost: &str,
    duration_secs: f64,
) -> String {
    row_json(
        flow,
        mode,
        payload,
        consumers,
        throughput,
        handler_cost,
        duration_secs,
    )
}

/// The marker the harness would derive for a zero handler on `flow` **in a
/// v6 document**, which is what these fixtures declare: publish flows carry
/// `no_handler`, the barrier-less flows (`consume_fifo`, `dlq_drain`) carry
/// `setup_bound`, everything else `framework`. `dlq_drain` gained a barrier
/// in v7 and so carries `framework` there; the tests that cross the boundary
/// patch the row rather than going through this.
fn cost_for(flow: &str) -> &'static str {
    match flow {
        "publish_single" | "publish_batch" => "no_handler",
        "consume_fifo" | "dlq_drain" => "setup_bound",
        _ => "framework",
    }
}

#[allow(clippy::too_many_arguments)]
fn row_json(
    flow: &str,
    mode: &str,
    payload: u64,
    consumers: u32,
    throughput: f64,
    handler_cost: &str,
    duration_secs: f64,
) -> String {
    // Since v3 every `consume_batch` row carries its batch knobs, and no
    // other flow's row may carry them.
    let batch_knobs = if flow == "consume_batch" {
        r#""max_batch_size": 500, "max_batch_age_ms": 200,"#
    } else {
        ""
    };
    // The marker is derived from the handler profile, so a sleeping-handler
    // marker needs a sleeping handler's label.
    let handler = if handler_cost == "handler_bound" || handler_cost == "handler_amortised" {
        "slow (50-300ms)"
    } else {
        "zero (no-op)"
    };
    // Barrier-less flows never record a setup window; the harness emits
    // `null` there.
    let setup_secs = if flow == "consume_fifo" || flow == "dlq_drain" {
        "null"
    } else {
        "0.4"
    };
    // Since v6 every row of a method-measured flow names its method and
    // carries that method's account whose counts derive the row's rate; a
    // rate too small for the requested window to hold five completions gets
    // a longer window.
    let (messages, method_and_drain, duration_secs) =
        method_fields(flow, throughput, duration_secs);
    format!(
        r#"{{
          "flow": "{flow}", "mode": "{mode}", "payload_bytes": {payload},
          "tier": "moderate", "messages": {messages}, "consumers": {consumers},
          "handler": "{handler}",
          "handler_cost": "{handler_cost}",
          "setup_secs": {setup_secs},
          {batch_knobs}
          {method_and_drain}
          "throughput_msg_per_sec": {throughput},
          "dispatch_p50_ms": 1.5, "dispatch_p95_ms": 4.0, "dispatch_p99_ms": 9.0,
          "e2e_p50_ms": 1.5, "e2e_p95_ms": 4.0, "e2e_p99_ms": 9.0,
          "scaling_efficiency": 1.0, "peak_rss_mb": 1.0, "cpu_pct": 100.0,
          "duration_secs": {duration_secs:?}
        }}"#
    )
}

/// The flows the harness measures by method (`chartgen::LOAD_FLOWS`).
const METHOD_FLOWS: &[&str] = &[
    "consumer_group",
    "consume_parallel",
    "consume_batch",
    "supervisor",
];

/// The `messages`, the method fields and the window of a fixture row. A
/// method-measured flow's row is a drain, as the published document's are,
/// with an account that derives exactly the row's rate (see
/// [`drain_account_json`]); a rate the requested window cannot hold five
/// completions of gets a window that can, since every rate on such a row is
/// re-derived from integer counts. Other flows keep the historical corpus of
/// 5,000, carry no method, and keep the window they were given.
fn method_fields(flow: &str, throughput: f64, duration_secs: f64) -> (u64, String, f64) {
    if !METHOD_FLOWS.contains(&flow) {
        return (5000, String::new(), duration_secs);
    }
    let completions = throughput * duration_secs;
    assert!(
        completions.is_finite() && completions <= 1e15,
        "a fixture rate of {throughput} msg/s over {duration_secs}s has no integer account; \
         use a flow measured one way only for such a row"
    );
    // A non-positive rate keeps its window: the fixture is only asked to be
    // well-formed JSON there, since `validate` refuses the rate itself first.
    let duration_secs = if throughput > 0.0 && completions < 5.0 {
        5.0 / throughput
    } else {
        duration_secs
    };
    drain_account_json(throughput, duration_secs, 0)
}

/// `("messages", "method": "drain", "drain": {…})` deriving exactly
/// `throughput`: `n = throughput × duration` completions inside a window
/// that opened at `9k − n` and closed at the end target `9k` of a corpus of
/// `10k`. `duplicates` redeliveries are folded into `deliveries`.
fn drain_account_json(throughput: f64, duration_secs: f64, duplicates: u64) -> (u64, String, f64) {
    let n = (throughput * duration_secs).round().max(5.0) as u64;
    // The window that makes `n / duration` the row's rate to the last bit,
    // since validation holds the two to floating-point slack.
    let duration_secs = if throughput > 0.0 {
        n as f64 / throughput
    } else {
        duration_secs
    };
    let k = n.div_ceil(9);
    let corpus = 10 * k;
    let end = 9 * k;
    let start = end - n;
    let deliveries = corpus + duplicates;
    (
        corpus,
        format!(
            r#""method": "drain",
          "drain": {{
            "corpus": {corpus}, "published": {corpus}, "fill_secs": 0.5, "producers": 4,
            "unique_at_start": {start}, "unique_at_end": {end}, "unique_final": {corpus},
            "deliveries": {deliveries}, "duplicates": {duplicates}
          }},"#
        ),
        duration_secs,
    )
}

/// A `framework` drain row whose account derives exactly the row's rate:
/// `n = throughput × duration` completions inside a window that opened at
/// `9k − n` and closed at the end target `9k` of a corpus of `10k`.
/// `duplicates` redeliveries are folded into `deliveries`.
fn drain_scenario(
    flow: &str,
    payload: u64,
    consumers: u32,
    throughput: f64,
    duration_secs: f64,
    duplicates: u64,
) -> String {
    let (corpus, method_and_drain, duration_secs) =
        drain_account_json(throughput, duration_secs, duplicates);
    let batch_knobs = if flow == "consume_batch" {
        r#""max_batch_size": 500, "max_batch_age_ms": 200,"#
    } else {
        ""
    };
    format!(
        r#"{{
          "flow": "{flow}", "mode": "parallel", "payload_bytes": {payload},
          "tier": "moderate", "messages": {corpus}, "consumers": {consumers},
          "handler": "zero (no-op)", "handler_cost": "framework", "setup_secs": 3.1,
          {batch_knobs}
          {method_and_drain}
          "throughput_msg_per_sec": {throughput},
          "dispatch_p50_ms": 1.5, "dispatch_p95_ms": 4.0, "dispatch_p99_ms": 9.0,
          "e2e_p50_ms": 1.5, "e2e_p95_ms": 4.0, "e2e_p99_ms": 9.0,
          "scaling_efficiency": 1.0, "peak_rss_mb": 1.0, "cpu_pct": 100.0,
          "duration_secs": {duration_secs:?}
        }}"#
    )
}

/// A v4 row whose marker is what the harness would derive for a zero handler:
/// publish flows carry `no_handler`, the barrier-less flows (`consume_fifo`,
/// `dlq_drain`) carry `setup_bound`, everything else is a
/// `framework` row with a separated window.
fn scenario(flow: &str, mode: &str, payload: u64, consumers: u32, throughput: f64) -> String {
    scenario_with_cost(flow, mode, payload, consumers, throughput, cost_for(flow))
}

/// An in-process run covering the slices every chart family reads; its
/// consume rows are drains, as the published document's are.
fn inmemory_run(representative: bool) -> String {
    let consume = |payload: u64, consumers: u32, throughput: f64| {
        scenario(
            "consume_parallel",
            "parallel",
            payload,
            consumers,
            throughput,
        )
    };
    let mut rows = Vec::new();
    for consumers in [1u32, 2, 4] {
        rows.push(consume(1024, consumers, 10_000.0 * f64::from(consumers)));
    }
    for payload in [64u64, 1024, 65536] {
        rows.push(consume(payload, 1, 10_000.0));
        rows.push(scenario("consume_fifo", "fifo", payload, 1, 4_000.0));
        rows.push(scenario("publish_single", "parallel", payload, 1, 50_000.0));
    }
    format!(
        r#"{{
          "backend": "inmemory",
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "representative": {representative},
          "results": [{}],
          "failures": [],
          "unsupported": [
            {{ "flow": "consume_batch", "reason": "run_batch is Kafka-only" }}
          ]
        }}"#,
        rows.join(",")
    )
}

fn parse(raw: &str) -> Document {
    serde_json::from_str(raw).expect("fixture should deserialise")
}

fn render_all(doc: &Document) -> Vec<(Family, String)> {
    Family::ALL
        .into_iter()
        .map(|f| {
            let svg = chartgen::render_to_string(doc, f, Mode::Light)
                .unwrap_or_else(|e| panic!("{f:?} should render: {e}"));
            (f, svg)
        })
        .collect()
}

// ── Rule 1: an unknown schema_version is a hard error ───────────────────────

#[test]
fn unknown_schema_version_is_rejected() {
    // An *older* version is refused the same as a newer one: through v3 a
    // row's duration included the group-join latency, so its throughput is
    // not a drain rate and must never reach a v4 axis.
    // v5 in particular: a v5 consume row without a load account was a
    // live-publish corpus, a v6 one is a drain, and nothing on the row says
    // which — so the immediate predecessor is refused like any other.
    for older in [2u32, 5] {
        let raw = document(&inmemory_run(true)).replace(
            "\"schema_version\": 6",
            &format!("\"schema_version\": {older}"),
        );
        let doc = parse(&raw);

        match chartgen::validate(&doc) {
            Err(ChartError::UnsupportedSchemaVersion { found, expected }) => {
                assert_eq!(found, older);
                assert_eq!(expected, chartgen::SCHEMA_VERSION);
            }
            other => panic!("expected UnsupportedSchemaVersion for v{older}, got {other:?}"),
        }
    }
}

#[test]
fn unknown_schema_version_blocks_every_chart() {
    // The rule has to bite at the render entry point too, not only in a
    // validate() a caller might forget: a document from another schema must
    // not be able to produce a single chart.
    // v8, not v7: v7 is an *open* version (see `SCHEMA_VERSIONS`), so using it
    // here would assert the opposite of the acceptance rule.
    let raw =
        document(&inmemory_run(true)).replace("\"schema_version\": 6", "\"schema_version\": 8");
    let doc = parse(&raw);

    for family in Family::ALL {
        assert!(
            matches!(
                chartgen::render_to_string(&doc, family, Mode::Light),
                Err(ChartError::UnsupportedSchemaVersion { .. })
            ),
            "{family:?} rendered a chart from an unknown schema version"
        );
    }
}

#[test]
fn both_open_schema_versions_are_accepted_and_the_row_rules_follow_the_version() {
    // Two versions are readable at once during the readiness-barrier
    // migration, and the point of the pair is that each document is held to
    // *its own* row rules rather than to the union of both. A v6 `dlq_drain`
    // row records no setup window; a v7 one does, because that flow gained a
    // barrier there.
    let dlq = |setup: &str, cost: &str| {
        scenario_with_cost("dlq_drain", "parallel", 64, 1, 4_000.0, cost)
            .replace("\"setup_secs\": null", &format!("\"setup_secs\": {setup}"))
    };
    let run = |row: &str| {
        format!(
            r#"{{
          "backend": "inmemory",
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "representative": true,
          "results": [{row}],
          "failures": [],
          "unsupported": []
        }}"#
        )
    };
    let v6 = document(&run(&dlq("null", "setup_bound")));
    chartgen::validate(&parse(&v6)).expect("a v6 dlq_drain row is still readable");

    // The v7 shape of the same row: the window its barrier excluded is
    // recorded, and with one recorded over a 2 s drain the marker the harness
    // derives is `framework`, not `setup_bound`. The marker/window pair moves
    // together for that reason — patching only the window trips the
    // cross-check, which is that guard doing its job.
    let v7 = document(&run(&dlq("0.4", "framework")))
        .replace("\"schema_version\": 6", "\"schema_version\": 7");
    chartgen::validate(&parse(&v7)).expect("a v7 dlq_drain row is readable");

    // And the rules do not leak across the boundary: the v7 row shape in a v6
    // document is the malformed row the v6 guard exists to catch.
    let mislabelled = document(&run(&dlq("0.4", "setup_bound")));
    match chartgen::validate(&parse(&mislabelled)) {
        Err(ChartError::MalformedRow { flow, what, .. }) => {
            assert_eq!(flow, "dlq_drain");
            assert!(what.contains("setup_secs"), "{what}");
        }
        other => panic!("expected MalformedRow for a v6 dlq row with a setup window: {other:?}"),
    }
}

#[test]
fn a_framework_dlq_row_is_refused_in_v6_and_published_in_v7() {
    // The marker half of the same boundary, and the one that decides whether
    // a number reaches an absolute axis: through v6 a `framework` `dlq_drain`
    // row was unproducible, so chartgen refused it outright; from v7 its
    // driver holds a barrier and the row is exactly what the charts are for.
    let row = scenario_with_cost("dlq_drain", "parallel", 64, 1, 4_000.0, "framework")
        .replace("\"setup_secs\": null", "\"setup_secs\": 0.4");
    let run = format!(
        r#"{{
          "backend": "inmemory",
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "representative": true,
          "results": [{row}],
          "failures": [],
          "unsupported": []
        }}"#
    );
    let v6 = document(&run);
    match chartgen::validate(&parse(&v6)) {
        Err(ChartError::MalformedRow { flow, .. }) => assert_eq!(flow, "dlq_drain"),
        other => panic!("expected MalformedRow for a v6 framework dlq row: {other:?}"),
    }

    let v7 = v6.replace("\"schema_version\": 6", "\"schema_version\": 7");
    chartgen::validate(&parse(&v7)).expect("a v7 framework dlq row is publishable");
}

#[test]
fn consume_fifo_stays_barrierless_on_both_sides_of_the_version_boundary() {
    // `dlq_drain` crossed at v7 and `consume_fifo` did not, so the pair is
    // the whole reason `barrierless_flows` takes a version rather than being
    // a constant — and the half that does *not* move is the half a migration
    // loses. FIFO's window still contains the publish of its own corpus, so
    // neither a recorded setup window nor a `framework` marker is a shape its
    // driver can write, in a v6 document or a v7 one.
    let fifo = |setup: &str, cost: &str| {
        scenario_with_cost("consume_fifo", "fifo", 64, 1, 4_000.0, cost)
            .replace("\"setup_secs\": null", &format!("\"setup_secs\": {setup}"))
    };
    let doc = |row: &str, version: u32| {
        document(&format!(
            r#"{{
          "backend": "inmemory",
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "representative": true,
          "results": [{row}],
          "failures": [],
          "unsupported": []
        }}"#
        ))
        .replace(
            "\"schema_version\": 6",
            &format!("\"schema_version\": {version}"),
        )
    };
    for version in [6u32, 7] {
        // The honest row passes in both.
        chartgen::validate(&parse(&doc(&fifo("null", "setup_bound"), version)))
            .unwrap_or_else(|e| panic!("v{version}: the honest fifo row was refused: {e}"));

        for (setup, cost) in [("0.4", "setup_bound"), ("0.4", "framework")] {
            match chartgen::validate(&parse(&doc(&fifo(setup, cost), version))) {
                Err(ChartError::MalformedRow { flow, what, .. }) => {
                    assert_eq!(flow, "consume_fifo");
                    assert!(what.contains("setup_secs"), "v{version}: {what}");
                }
                other => panic!("v{version} / {cost}: expected MalformedRow, got {other:?}"),
            }
        }
        // And the marker on its own, with the row's own `null` under it.
        match chartgen::validate(&parse(&doc(&fifo("null", "framework"), version))) {
            Err(ChartError::MalformedRow { flow, .. }) => assert_eq!(flow, "consume_fifo"),
            other => {
                panic!("v{version}: expected MalformedRow for a framework fifo row: {other:?}")
            }
        }
    }
}

// ── Rule 6: an unclassifiable handler_cost is a hard error ──────────────────

#[test]
fn an_unknown_handler_cost_is_rejected_and_blocks_every_chart() {
    // Every publishability decision keys on the marker, so a value outside
    // the closed set would silently fall out of every filter — a row dropped
    // by filter reads exactly like a row that never existed.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario_with_cost(
            "consume_parallel",
            "parallel",
            1024,
            1,
            10_000.0,
            "warp_speed"
        )
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));

    match chartgen::validate(&doc) {
        Err(ChartError::UnknownHandlerCost {
            backend,
            flow,
            value,
        }) => {
            assert_eq!(backend, "kafka");
            assert_eq!(flow, "consume_parallel");
            assert_eq!(value, "warp_speed");
        }
        other => panic!("expected UnknownHandlerCost, got {other:?}"),
    }
    for family in Family::ALL {
        assert!(
            matches!(
                chartgen::render_to_string(&doc, family, Mode::Light),
                Err(ChartError::UnknownHandlerCost { .. })
            ),
            "{family:?} rendered a chart from an unclassifiable row"
        );
    }
}

#[test]
fn a_missing_handler_cost_on_a_v4_row_is_rejected() {
    // A v4 document whose rows lack the marker deserialises (the field
    // defaults so *older* documents fail by version, which is the legible
    // refusal) — but on a current-version row the absent marker must then be
    // refused here, not defaulted into "not framework" and quietly filtered.
    let raw = document(&inmemory_run(true)).replace(r#""handler_cost": "framework","#, "");
    assert!(
        !raw.contains("\"handler_cost\": \"framework\""),
        "the fixture edit should have removed the framework markers"
    );
    let doc = parse(&raw);

    match chartgen::validate(&doc) {
        Err(ChartError::UnknownHandlerCost { value, .. }) => assert_eq!(value, ""),
        other => panic!("expected UnknownHandlerCost for a missing marker, got {other:?}"),
    }
}

// ── Marker semantics: what each handler_cost may and may not produce ────────

#[test]
fn a_setup_bound_row_never_plots_an_absolute_drain_rate() {
    // A representative backend whose consume_parallel windows could not be
    // separated: the throughput is a mixture of setup and drain. The line
    // charts must not plot it — and must say why the backend is absent,
    // because a silent absence reads as "we forgot to measure it".
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{},{}], "failures": [], "unsupported": []
        }}"#,
        // No recorded setup window: the driver never separated setup from
        // drain, which is the long-window way a barrier flow ends up
        // setup-bound.
        scenario_with_cost(
            "consume_parallel",
            "parallel",
            1024,
            1,
            424_242.0,
            "setup_bound"
        )
        .replace("\"setup_secs\": 0.4", "\"setup_secs\": null"),
        scenario_with_cost(
            "consume_parallel",
            "parallel",
            64,
            1,
            434_343.0,
            "setup_bound"
        )
        .replace("\"setup_secs\": 0.4", "\"setup_secs\": null")
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));

    for family in [Family::ThroughputVsConsumers, Family::ThroughputVsPayload] {
        let svg =
            chartgen::render_to_string(&doc, family, Mode::Light).expect("chart should render");
        for magnitude in ["424242", "424.2k", "434343", "434.3k"] {
            assert!(
                !svg.contains(magnitude),
                "{family:?} published the setup-bound magnitude {magnitude}"
            );
        }
        let caption = texts(&svg)
            .into_iter()
            .map(|(_, _, _, t)| t)
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            caption.contains("kafka: measured, but no drain rate")
                && caption.contains("coordination cost"),
            "{family:?} must name the backend whose slice is setup-bound only: {caption}"
        );
        assert!(
            svg.contains("no drain rate is published"),
            "{family:?} must say why no value is plotted"
        );
    }
}

#[test]
fn the_sequenced_bar_is_a_labelled_lower_bound() {
    // Sequenced consume holds no readiness barrier in any version — its
    // window contains the publish of its own corpus — so its rows are always
    // setup-bound. The ordering-cost chart keeps the bar — losing it would
    // gut the one chart that shows what ordering costs — but as a muted,
    // caption-qualified lower bound rather than a false absolute.
    let svg = chartgen::render_to_string(
        &parse(&document(&inmemory_run(true))),
        Family::ParallelVsSequenced,
        Mode::Light,
    )
    .expect("chart should render");

    assert!(
        svg.contains("lower bound"),
        "the sequenced bar must be labelled a lower bound"
    );
    assert!(
        svg.contains("at least the bar shown"),
        "the caption must say which direction the bound points"
    );
}

#[test]
fn a_published_batch_bar_names_its_knobs() {
    // Since v3 the batch knobs are what distinguish two otherwise
    // byte-identical `consume_batch` rows, so a chart that publishes a batch
    // number without them is a bar with no stated batch size.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_batch", "batch", 64, 1, 80_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));

    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    assert!(
        svg.contains("up to 500 messages or 200 ms per batch"),
        "the batch bar must state the knobs it ran with"
    );
}

#[test]
fn batch_knob_captions_group_the_backends_that_share_them() {
    // The knobs are per backend only because one backend can differ. Once
    // any two disagree the caption used to degenerate to a line per backend,
    // so a six-backend document spent six lines saying two things — and the
    // caption block has a fixed budget before the chart body has no room
    // left. Backends that ran the same knobs share a line.
    let batch = |backend: &str, size: u64| {
        format!(
            r#"{{
              "backend": "{backend}", "representative": true,
              "results": [{}], "failures": [], "unsupported": []
            }}"#,
            scenario("consume_batch", "batch", 64, 1, 80_000.0).replace(
                r#""max_batch_size": 500"#,
                &format!(r#""max_batch_size": {size}"#)
            )
        )
    };
    // Five backends on the pinned size, one clamped — the shape the published
    // matrix produces, SQS capping `ReceiveMessage` at 10.
    let runs = [
        inmemory_run(true),
        batch("kafka", 500),
        batch("nats", 500),
        batch("rabbitmq", 500),
        batch("redis", 500),
        batch("sqs", 10),
    ]
    .join(",");
    let doc = parse(&document(&runs));

    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("a six-backend document must still leave room for the chart body");

    assert!(
        svg.contains(
            "kafka, nats, rabbitmq, redis / batch: up to 500 messages or 200 ms per batch"
        ),
        "backends sharing the knobs must share one caption line"
    );
    assert!(
        svg.contains("sqs / batch: up to 10 messages or 200 ms per batch"),
        "the backend that differs must still be named with its own knobs"
    );
    assert_eq!(
        svg.matches("ms per batch").count(),
        2,
        "one line per distinct knob pair, not one per backend"
    );
}

#[test]
fn a_sleeping_handler_row_never_reaches_a_throughput_chart() {
    // A handler_bound row's throughput is the simulated sleep, not shove.
    // Its magnitude must not appear in any throughput family — not as a bar,
    // not as a line point, and not by stretching the axis.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{},{}], "failures": [], "unsupported": []
        }}"#,
        scenario_with_cost(
            "consume_parallel",
            "parallel",
            1024,
            1,
            30_000.0,
            "framework"
        ),
        scenario_with_cost(
            "consume_parallel",
            "parallel",
            1024,
            1,
            9_876_543.0,
            "handler_bound"
        )
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));

    for family in [
        Family::ThroughputVsConsumers,
        Family::ThroughputVsPayload,
        Family::ParallelVsSequenced,
    ] {
        let svg =
            chartgen::render_to_string(&doc, family, Mode::Light).expect("chart should render");
        for magnitude in ["9876543", "9.9M", "9.8M", "11.3M", "11M"] {
            assert!(
                !svg.contains(magnitude),
                "{family:?} let a sleeping-handler magnitude reach the chart: {magnitude}"
            );
        }
    }
}

// ── Rule 2: representative:false never plots an absolute value ──────────────

#[test]
fn non_representative_backend_never_plots_an_absolute_value() {
    // A LocalStack-shaped run whose throughputs are deliberately far larger
    // than the representative backend's, so if any of them reached the axis
    // the axis maximum would move.
    let sqs = format!(
        r#"{{
          "backend": "sqs",
          "broker": {{ "name": "LocalStack", "version": "3", "deployment": "docker" }},
          "representative": false,
          "results": [{}],
          "failures": [],
          "unsupported": []
        }}"#,
        [
            scenario("consume_parallel", "parallel", 1024, 1, 987_654.0),
            scenario("consume_parallel", "parallel", 1024, 2, 876_543.0),
            scenario("consume_parallel", "parallel", 64, 1, 765_432.0),
            scenario("consume_fifo", "fifo", 1024, 1, 654_321.0),
        ]
        .join(",")
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), sqs)));

    for (family, svg) in render_all(&doc) {
        // No magnitude of the non-representative run may appear anywhere in
        // the file — not as a datum, not as an axis tick, not as a label.
        // This holds for every family, including the in-process-only one.
        for magnitude in ["987654", "876543", "765432", "654321", "987.7k", "988k"] {
            assert!(
                !svg.contains(magnitude),
                "{family:?} leaked the non-representative magnitude {magnitude}"
            );
        }

        if family == Family::FrameworkOverhead {
            // This family is the in-process backend by definition — "what does
            // shove itself cost" is only meaningful with the broker removed.
            // It does not silently drop the other backends so much as never
            // claim to cover them, so it must say so on its face.
            assert!(
                svg.contains("in-process") && svg.contains("broker removed"),
                "the framework-overhead chart must state its in-process-only scope"
            );
            continue;
        }
        if family == Family::DispatchLatency {
            // The refusal panel publishes no run at all, so there is no bar
            // to label; the magnitude-leak assertions above still hold.
            assert!(
                svg.contains("no publishable dispatch-latency measurement"),
                "the latency panel must state its refusal"
            );
            continue;
        }

        assert!(
            svg.contains("shape only") && svg.contains("not representative"),
            "{family:?} must label the non-representative run"
        );
        assert!(
            svg.contains("LocalStack, not AWS"),
            "{family:?} must say why the run is not representative"
        );
    }
}

#[test]
fn a_non_representative_run_does_not_stretch_the_axis() {
    let base = parse(&document(&inmemory_run(true)));
    let with_sqs = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        format_args!(
            r#"{{
              "backend": "sqs", "representative": false,
              "results": [{}], "failures": [], "unsupported": []
            }}"#,
            scenario("consume_parallel", "parallel", 1024, 1, 5_000_000.0)
        )
    )));

    // Adding a 5M msg/s non-representative series must not change the axis of
    // the representative data. If it did, every published number would be
    // squashed into the bottom of a chart scaled by LocalStack.
    // The y tick labels ARE the axis: extract every tick in the y-label
    // area and compare the sets. Counting two hard-coded linear tick strings
    // would go vacuously green on the log axis (zero == zero proves
    // nothing); the full set comparison survives any axis shape. The x-band
    // alone is not enough — the title and caption block are left-anchored in
    // the same band, and the sqs document legitimately grows a caption line —
    // so the probe also requires the fmt_count shape (digits, '.', k/M).
    let axis_of = |doc: &Document| -> Vec<String> {
        let svg = chartgen::render_to_string(doc, Family::ThroughputVsConsumers, Mode::Light)
            .expect("chart should render");
        let ticks: Vec<String> = texts(&svg)
            .into_iter()
            .filter(|(x, _, _, c)| *x < Y_TICK_BAND_X && tick_shaped(c))
            .map(|(_, _, _, c)| c)
            .collect();
        assert!(
            !ticks.is_empty(),
            "no y tick labels found — the probe went blind"
        );
        ticks
    };
    assert_eq!(
        axis_of(&base),
        axis_of(&with_sqs),
        "a non-representative series changed the representative axis"
    );
}

// ── Rule 3: unsupported[] is an explicit marker, never a zero ───────────────

#[test]
fn unsupported_flow_is_marked_not_zeroed_and_not_dropped() {
    let svg = chartgen::render_to_string(
        &parse(&document(&inmemory_run(true))),
        Family::FrameworkOverhead,
        Mode::Light,
    )
    .expect("chart should render");

    // The flow is on the axis (not silently dropped, which reads as "we
    // forgot"), carries the not-supported marker, and its reason is stated.
    assert!(
        svg.contains("consume_batch"),
        "unsupported flow left the axis"
    );
    assert!(svg.contains("n/s"), "no not-supported marker drawn");
    assert!(
        svg.contains("run_batch is Kafka-only"),
        "the reason from unsupported[] is not rendered"
    );
    // The caption is the document's own reason, verbatim: a declared entry
    // whose reason says "not measured" must not be promoted into a
    // "not supported" library claim by caption prose.
    assert!(
        !svg.contains("not supported —"),
        "chartgen must not prefix its own capability claim onto the reason"
    );
}

#[test]
fn a_supported_but_unmeasured_flow_is_named_not_dropped() {
    // `supervisor` is supported on every backend and is not in the fixture's
    // `unsupported[]`. Drawing an "n/s" column would claim a capability hole
    // that does not exist; dropping it without a word is the omission the
    // marker rule exists to prevent. It must be named in the caption.
    let svg = chartgen::render_to_string(
        &parse(&document(&inmemory_run(true))),
        Family::FrameworkOverhead,
        Mode::Light,
    )
    .expect("chart should render");

    // Slice-scoped on purpose: "not measured in this run" was a false claim
    // for a flow measured at coordinates outside the chart's slice.
    assert!(
        svg.contains("no measurement for this slice in this run"),
        "supported-but-unmeasured flows are dropped without a word"
    );
    assert!(
        svg.contains("supervisor"),
        "the unmeasured flow is not named"
    );
}

#[test]
fn a_backend_absent_from_a_slice_is_named_rather_than_omitted() {
    // A backend measured for one flow but not the chart's slice must still be
    // accounted for in words. Omission is the failure mode rule 3 exists for.
    let sparse = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [],
          "unsupported": [{{ "flow": "broadcast", "reason": "not measured on this host" }}]
        }}"#,
        scenario("publish_single", "parallel", 64, 1, 1_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), sparse)));

    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("should render");
    // The wording matters as much as the mention: this is a gap in the run,
    // and captioning it "not supported" would publish a false capability
    // claim about the library on the chart's face.
    assert!(
        svg.contains("kafka: no measurement for this slice"),
        "a backend outside the slice was dropped without a word"
    );
    assert!(
        svg.contains("not a capability hole"),
        "the caption must say the absence is a gap, not a missing capability"
    );
    assert!(
        !svg.contains("kafka: not supported"),
        "a mere gap must never be published as a capability hole"
    );
}

// ── Rule 4: provenance in every caption ─────────────────────────────────────

#[test]
fn every_chart_renders_the_provenance_block() {
    let doc = parse(&document(&inmemory_run(true)));
    for (family, svg) in render_all(&doc) {
        for token in [
            "2026-08-31T22:10:30Z",
            "0.14.0",
            "aarch64 (6c / 15 GB)",
            "rustc 1.91.1",
            // The handler profile the dataset ran under is provenance too: a
            // no-op-handler dataset is a deliberate choice, stated on the
            // artifact rather than in a PR thread.
            "handler: zero (no-op)",
        ] {
            assert!(
                svg.contains(token),
                "{family:?} caption is missing provenance token {token}"
            );
        }
    }
}

// ── Rule 5: an empty results[] that is not fully declared is a hard error ───

#[test]
fn silently_empty_run_is_rejected() {
    let broken = r#"{
      "backend": "redis", "representative": true,
      "results": [], "failures": [],
      "unsupported": [{ "flow": "broadcast", "reason": "declared, but only one of ten" }]
    }"#;
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), broken)));

    match chartgen::validate(&doc) {
        Err(ChartError::SilentlyEmptyRun { backend, missing }) => {
            assert_eq!(backend, "redis");
            assert!(
                missing.contains(&"consume_parallel".to_string()),
                "the undeclared flows should be named: {missing:?}"
            );
            assert!(
                !missing.contains(&"broadcast".to_string()),
                "a declared flow must not be reported as undeclared"
            );
        }
        other => panic!("expected SilentlyEmptyRun, got {other:?}"),
    }
}

#[test]
fn empty_run_is_allowed_when_every_flow_is_declared_unsupported() {
    // The legitimate shape of an empty run: nothing measured *because* nothing
    // is supported. This must not be swept up by rule 5.
    let declared: Vec<String> = chartgen::KNOWN_FLOWS
        .iter()
        .map(|f| format!(r#"{{ "flow": "{f}", "reason": "capability absent on this backend" }}"#))
        .collect();
    let run = format!(
        r#"{{
          "backend": "sqs", "representative": true,
          "results": [], "failures": [], "unsupported": [{}]
        }}"#,
        declared.join(",")
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));

    assert!(
        chartgen::validate(&doc).is_ok(),
        "a fully-declared empty run must be accepted"
    );
}

#[test]
fn framework_overhead_requires_the_in_process_run() {
    // "What does shove itself cost" has no meaning without the broker-free
    // baseline, so a document without one must fail rather than render a
    // chart of whatever backend happens to be present.
    let kafka_only = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 1024, 1, 1_000.0)
    );
    let doc = parse(&document(&kafka_only));

    assert!(
        matches!(
            chartgen::render_to_string(&doc, Family::FrameworkOverhead, Mode::Light),
            Err(ChartError::MissingInProcessRun)
        ),
        "framework overhead rendered without an in-process run"
    );
}

// ── Determinism: the committed-artifact byte-compare depends on it ──────────

#[test]
fn rendering_twice_produces_identical_bytes() {
    let doc = parse(&document(&inmemory_run(true)));
    for family in Family::ALL {
        for mode in Mode::ALL {
            let first = chartgen::render_to_string(&doc, family, mode).expect("first render");
            let second = chartgen::render_to_string(&doc, family, mode).expect("second render");
            assert_eq!(
                first, second,
                "{family:?} ({mode:?}) is not byte-deterministic"
            );
        }
    }
}

#[test]
fn output_carries_no_wall_clock_and_no_external_reference() {
    // A generation timestamp would make the SVG differ on every run by
    // construction, and an external font or stylesheet silently drops under
    // raw.githubusercontent's `default-src 'none'` CSP.
    let doc = parse(&document(&inmemory_run(true)));
    for (family, svg) in render_all(&doc) {
        // Every date-shaped token in the file must be the fixture's own
        // generated_at — a calendar-window check ("no 2026-09") would stop
        // guarding the day the calendar passed it.
        for (i, _) in svg.match_indices("20") {
            let token: String = svg[i..].chars().take(10).collect();
            let bytes = token.as_bytes();
            let is_date = token.len() == 10
                && bytes[..4].iter().all(u8::is_ascii_digit)
                && bytes[4] == b'-'
                && bytes[5..7].iter().all(u8::is_ascii_digit)
                && bytes[7] == b'-'
                && bytes[8..10].iter().all(u8::is_ascii_digit);
            if is_date {
                assert!(
                    doc.generated_at.starts_with(&token),
                    "{family:?} rendered a date that is not the document's: {token}"
                );
            }
        }
        // The SVG namespace declaration is the one legitimate URI in the file:
        // it names the dialect, it is never fetched. Everything else that could
        // pull a byte over the network is banned, because under
        // raw.githubusercontent's `default-src 'none'` CSP it silently drops
        // and the chart renders with pieces missing.
        let body = svg.replace(r#"xmlns="http://www.w3.org/2000/svg""#, "");
        for forbidden in [
            "http://",
            "https://",
            "@import",
            "<script",
            "xlink:href",
            "<image",
            "url(",
        ] {
            assert!(
                !body.contains(forbidden),
                "{family:?} is not self-contained: found {forbidden}"
            );
        }
        assert!(
            svg.contains("sans-serif"),
            "{family:?} should name a generic font family the viewer resolves"
        );
    }
}

#[test]
fn each_variant_paints_its_surface_and_only_its_palette() {
    // Theming is structural: each variant paints exactly one canvas-sized
    // rect — its own surface — and every colour it emits comes from that
    // mode's validated palette (chrome roles, series slots, and the
    // pre-blended muted fills). A colour outside the whitelist is either an
    // eyeballed hex or a leak from the other mode; both are refused.
    let doc = parse(&document(&inmemory_run(true)));
    for mode in Mode::ALL {
        let allowed = mode.allowed_hexes();
        for family in Family::ALL {
            let svg = chartgen::render_to_string(&doc, family, mode)
                .unwrap_or_else(|e| panic!("{family:?} ({mode:?}) should render: {e}"));
            // `rgb(...)` spellings are refused outright so a colour cannot
            // dodge the whitelist by notation.
            assert!(
                !svg.contains("rgb("),
                "{family:?} ({mode:?}) uses an rgb() colour"
            );
            for hex in svg.split('#').skip(1).filter_map(|rest| rest.get(..6)) {
                if !hex.chars().all(|c| c.is_ascii_hexdigit()) {
                    continue;
                }
                assert!(
                    allowed.contains(&hex.to_uppercase()),
                    "{family:?} ({mode:?}) emits #{hex}, which is not in the \
                     mode's validated palette"
                );
            }
            // Exactly two canvas-sized rects: the painted surface and the
            // hairline border ring. Anything else painting the canvas is a
            // second background.
            let (full_size, _) = full_size_rects(&svg);
            assert_eq!(
                full_size, 2,
                "{family:?} ({mode:?}) should paint exactly its surface and \
                 its border ring"
            );
        }
    }
}

#[test]
fn the_two_variants_differ_in_ink_and_agree_on_content() {
    // The dark file is a selected palette, not a recolor of the light one —
    // but the two variants must say exactly the same thing: same text, same
    // captions, same markers. Only the ink may differ.
    let doc = parse(&document(&inmemory_run(true)));
    for family in Family::ALL {
        let light =
            chartgen::render_to_string(&doc, family, Mode::Light).expect("light should render");
        let dark =
            chartgen::render_to_string(&doc, family, Mode::Dark).expect("dark should render");
        assert_ne!(light, dark, "{family:?}: the dark variant is not themed");
        let words =
            |svg: &str| -> Vec<String> { texts(svg).into_iter().map(|(_, _, _, c)| c).collect() };
        assert_eq!(
            words(&light),
            words(&dark),
            "{family:?}: the two variants disagree about published content"
        );
    }
}

// ── Layout: nothing may run off the canvas ──────────────────────────────────

/// One attribute's raw value out of an SVG element chunk. Every element
/// parser below shares this, so a quoting or format quirk in the emitted
/// SVG gets fixed in one place — each caller keeps its own policy for a
/// missing value.
fn svg_attr(chunk: &str, name: &str) -> Option<String> {
    let key = format!("{name}=\"");
    let start = chunk.find(&key)? + key.len();
    let rest = chunk.get(start..)?;
    let stop = rest.find('"')?;
    rest.get(..stop).map(str::to_string)
}

/// The suite's wide-fallback-font extent model: 0.55em per character,
/// over-estimating a proportional face — the conservative direction for
/// every fits-on-canvas assertion built on it.
fn est_width(size: f64, content: &str) -> f64 {
    content.chars().count() as f64 * size * 0.55
}

/// What a y-axis tick label may look like: `fmt_count`'s output alphabet,
/// including the exponent spellings ("1e-7") that deep sub-unit floors
/// produce, and always starting with a digit — which fences the widened
/// alphabet against a dash-or-e-named fixture backend whose flipped end
/// label could stray into the tick band. Shared by every axis probe so the
/// alphabet cannot drift.
fn tick_shaped(c: &str) -> bool {
    // An optional leading '-' keeps a future signed axis's ticks visible to
    // every probe; the digit-start rule on the rest fences dash-or-e-named
    // fixture backends out of the tick band.
    let body = c.strip_prefix('-').unwrap_or(c);
    body.starts_with(|ch: char| ch.is_ascii_digit())
        && body
            .chars()
            .all(|ch| ch.is_ascii_digit() || matches!(ch, '.' | 'k' | 'M' | 'e' | '-'))
}

/// Every `<text>` in the file, as (x, y, font-size, content).
fn texts(svg: &str) -> Vec<(f64, f64, f64, String)> {
    let mut out = Vec::new();
    for chunk in svg.split("<text ").skip(1) {
        let Some(end) = chunk.find("</text>") else {
            continue;
        };
        let (head, body) = chunk.split_at(chunk.find('>').unwrap_or(0));
        let attr = |name: &str| svg_attr(head, name);
        // f64 with a loud failure: an unparseable coordinate silently
        // becoming 0 would vacuously pass every overflow assertion built on
        // this helper.
        let parse_coord = |v: Option<String>| -> f64 {
            v.map(|v| {
                v.parse::<f64>()
                    .unwrap_or_else(|_| panic!("unparseable coordinate {v:?}"))
            })
            .unwrap_or(0.0)
        };
        let x = parse_coord(attr("x"));
        let y = parse_coord(attr("y"));
        let size = attr("font-size")
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0);
        let content = body[..end.saturating_sub(head.len())]
            .trim_start_matches('>')
            .trim()
            .to_string();
        out.push((x, y, size, content));
    }
    out
}

/// Every `<circle>` in the file, as (cx, cy, r, fill).
fn circles(svg: &str) -> Vec<(f64, f64, f64, String)> {
    let mut out = Vec::new();
    for chunk in svg.split("<circle ").skip(1) {
        let attr = |name: &str| svg_attr(chunk, name);
        let coord = |v: Option<String>| -> f64 {
            v.and_then(|v| v.parse().ok())
                .unwrap_or_else(|| panic!("circle with an unparseable coordinate"))
        };
        out.push((
            coord(attr("cx")),
            coord(attr("cy")),
            coord(attr("r")),
            attr("fill").unwrap_or_default(),
        ));
    }
    out
}

/// The number of canvas-sized rects in the file. Both background probes
/// share this one definition of "canvas-sized" (the painted surface and the
/// border ring), so a regression cannot pass one test and fail the other by
/// a diverged threshold.
fn full_size_rects(svg: &str) -> (usize, usize) {
    let mut full = 0;
    let mut total = 0;
    for rect in svg.split("<rect ").skip(1) {
        // Missing-value policy here: an unparseable dimension counts as 0
        // (not canvas-sized), which errs toward failing the "exactly two
        // canvas-sized rects" assertion loudly.
        let attr = |name: &str| -> f64 {
            svg_attr(rect, name)
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0)
        };
        total += 1;
        if attr("width") >= f64::from(chartgen::WIDTH) * 0.9
            && attr("height") >= f64::from(chartgen::HEIGHT) * 0.9
        {
            full += 1;
        }
    }
    (full, total)
}

#[test]
fn no_text_runs_off_the_canvas() {
    // An `unsupported[]` reason is a full sentence. Left unwrapped it walks off
    // the right edge, and a reason the reader cannot see is the same as no
    // reason — which is the failure rule 3 exists to prevent.
    let long_reason = "SQS has no per-process fan-out primitive that shove manages, because \
                       per-process fan-out there needs a real queue plus an SNS subscription \
                       whose lifecycle shove does not own, and a leaked queue costs money forever";
    let run = format!(
        r#"{{
          "backend": "sqs", "representative": true,
          "results": [{}], "failures": [],
          "unsupported": [{{ "flow": "consume_parallel", "reason": "{long_reason}" }}]
        }}"#,
        scenario("publish_single", "parallel", 64, 1, 10.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));

    for (family, svg) in render_all(&doc) {
        for (x, y, size, content) in texts(&svg) {
            assert!(
                (0.0..=f64::from(chartgen::HEIGHT)).contains(&y),
                "{family:?}: text baseline y={y} is outside the canvas: {content:?}"
            );
            // A start-anchored run of text must end inside the canvas.
            let width = est_width(size, &content);
            if x == 24.0 {
                assert!(
                    x + width <= f64::from(chartgen::WIDTH),
                    "{family:?}: text runs to {:.0}px, past the {}px edge: {content:?}",
                    x + width,
                    chartgen::WIDTH
                );
            }
            // Center-anchored text (the refusal panel's block, category
            // labels) escapes the start-anchored check above; hold its
            // half-extent inside both edges.
            if x == f64::from(chartgen::WIDTH) / 2.0 {
                assert!(
                    x - width / 2.0 >= 0.0 && x + width / 2.0 <= f64::from(chartgen::WIDTH),
                    "{family:?}: centered text spans past a canvas edge: {content:?}"
                );
            }
        }
    }
}

#[test]
fn long_reasons_are_wrapped_not_truncated() {
    // Wrapping must preserve the whole reason: dropping the tail would hide
    // exactly the part that explains the capability hole.
    let reason = "run_batch is implemented only for the Kafka backend; no other backend \
                  exposes a batch consume primitive";
    let run = format!(
        r#"{{
          "backend": "nats", "representative": true,
          "results": [{}], "failures": [],
          "unsupported": [{{ "flow": "consume_parallel", "reason": "{reason}" }}]
        }}"#,
        scenario("publish_single", "parallel", 64, 1, 10.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("renders");

    let joined: String = texts(&svg)
        .into_iter()
        .map(|(_, _, _, c)| c)
        .collect::<Vec<_>>()
        .join(" ");
    for fragment in ["run_batch is implemented only", "batch consume primitive"] {
        assert!(
            joined.contains(fragment),
            "the reason lost {fragment:?} — wrapped text must keep every word"
        );
    }
}

// ── The version gate fires before typed deserialisation ─────────────────────

#[test]
fn a_foreign_version_is_refused_by_version_even_when_fields_are_missing() {
    // A v2 document may lack fields v4 requires. The refusal must name the
    // version — the actual problem — not whichever missing field serde
    // happens to trip on first.
    let raw = r#"{ "schema_version": 2, "runs": [ { "backend": "kafka" } ] }"#;
    match chartgen::parse_str(raw) {
        Err(ChartError::UnsupportedSchemaVersion { found, expected }) => {
            assert_eq!(found, 2);
            assert_eq!(expected, chartgen::SCHEMA_VERSION);
        }
        other => panic!("expected UnsupportedSchemaVersion, got {other:?}"),
    }
}

// ── Per-row invariants are hard errors ───────────────────────────────────────

#[test]
fn a_zero_throughput_row_is_rejected() {
    // A zero rate is a failed measurement wearing a row's clothes — the
    // harness records those in failures[], so one in results[] must refuse,
    // not be quietly reclassified as "not measured".
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 0.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { backend, what, .. }) => {
            assert_eq!(backend, "kafka");
            assert!(what.contains("throughput"), "wrong invariant named: {what}");
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn an_empty_handler_label_is_rejected() {
    // The provenance line states the handler profile on every chart; a row
    // without the label would silently un-state that disclosure.
    let raw =
        document(&inmemory_run(true)).replace(r#""handler": "zero (no-op)","#, r#""handler": "","#);
    let doc = parse(&raw);
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(
                what.contains("handler label"),
                "wrong invariant named: {what}"
            );
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn batch_knobs_must_match_the_row_flow_in_both_directions() {
    // A knob-less consume_batch row publishes a bar with no stated batch
    // size; knobs on a non-batch row caption a batch that never ran.
    let knobless = scenario("consume_batch", "batch", 64, 1, 1_000.0)
        .replace(r#""max_batch_size": 500, "max_batch_age_ms": 200,"#, "");
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{knobless}], "failures": [], "unsupported": []
        }}"#
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("missing its batch knobs"), "{what}");
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }

    let knobbed = scenario("consume_parallel", "parallel", 64, 1, 1_000.0).replace(
        r#""handler_cost""#,
        r#""max_batch_size": 500, "max_batch_age_ms": 200, "handler_cost""#,
    );
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{knobbed}], "failures": [], "unsupported": []
        }}"#
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("non-batch row carries batch knobs"), "{what}");
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

// ── Failed cells are named, never silently absent ────────────────────────────

#[test]
fn a_failed_cell_in_a_slice_is_named_in_the_caption() {
    // A failed cell is absent from results[]; without the note the line just
    // looks like a smaller sweep.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}],
          "failures": [{{
            "flow": "consume_parallel", "mode": "parallel", "payload_bytes": 64,
            "tier": "moderate", "messages": 150000, "consumers": 4,
            "handler": "zero (no-op)", "method": "drain", "error": "timeout after 60s"
          }}],
          "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 9_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    assert!(
        svg.contains("kafka: 1 cell in this slice failed to run"),
        "a failed cell must be named in the caption"
    );
    assert!(
        svg.contains("absent, not zero"),
        "the caption must say how to read the absence"
    );
}

#[test]
fn failure_captions_group_the_backends_that_lost_the_same_count() {
    // The note names a backend and a count, and says the same sentence about
    // both. A line per backend spends the caption budget restating it: the
    // slice a failure is most likely to land in already carries the mode
    // notes, the batch knobs, the drain account and the provenance, so on a
    // six-backend document two failed backends are the difference between a
    // chart and a refusal. Backends that lost the same number of cells share
    // a line, named in document order.
    let failing = |backend: &str, consumers: u32| {
        format!(
            r#"{{
              "backend": "{backend}", "representative": true,
              "results": [{}],
              "failures": [{{
                "flow": "consume_parallel", "mode": "parallel", "payload_bytes": 64,
                "tier": "moderate", "messages": 150000, "consumers": {consumers},
                "handler": "zero (no-op)", "method": "drain", "error": "timeout after 60s"
              }}],
              "unsupported": []
            }}"#,
            scenario("consume_parallel", "parallel", 64, 1, 9_000.0)
        )
    };
    let runs = [inmemory_run(true), failing("kafka", 4), failing("nats", 8)].join(",");
    let doc = parse(&document(&runs));

    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");

    assert!(
        svg.contains("kafka, nats: 1 cell in this slice failed to run"),
        "backends that lost the same count share one caption line"
    );
    assert_eq!(
        svg.matches("in this slice failed to run").count(),
        1,
        "the two backends share one line rather than taking one each"
    );
    assert!(
        svg.contains("absent, not zero"),
        "the grouped line must still say how to read the absence"
    );
}

#[test]
fn failure_captions_keep_backends_with_different_counts_apart() {
    // Grouping is by what the line says. Two backends that lost different
    // numbers of cells do not say the same thing, so they keep their own
    // lines — ordered by count, so the ordering does not depend on which
    // backend the harness happened to measure first.
    let failed_cell = |consumers: u32| {
        format!(
            r#"{{
              "flow": "consume_parallel", "mode": "parallel", "payload_bytes": 64,
              "tier": "moderate", "messages": 150000, "consumers": {consumers},
              "handler": "zero (no-op)", "method": "drain", "error": "timeout after 60s"
            }}"#
        )
    };
    let run = |backend: &str, failures: &str| {
        format!(
            r#"{{
              "backend": "{backend}", "representative": true,
              "results": [{}], "failures": [{failures}], "unsupported": []
            }}"#,
            scenario("consume_parallel", "parallel", 64, 1, 9_000.0)
        )
    };
    let runs = [
        inmemory_run(true),
        run("kafka", &format!("{},{}", failed_cell(4), failed_cell(8))),
        run("nats", &failed_cell(4)),
    ]
    .join(",");
    let doc = parse(&document(&runs));

    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");

    assert!(
        svg.contains("nats: 1 cell in this slice failed to run"),
        "a backend that lost one cell says one"
    );
    assert!(
        svg.contains("kafka: 2 cells in this slice failed to run"),
        "a backend that lost two says two"
    );
}

#[test]
fn the_grouped_failure_note_fits_one_caption_line_with_every_backend_named() {
    // Grouping backends onto one line only saves that line if the grouped
    // sentence itself fits: a caption line is NOTE_WRAP characters, and the
    // wording wrapped onto a second line as soon as three backends were
    // named. The worst case is the whole sealed backend set losing the same
    // cell — which is the expected shape here, since the cell the published
    // document already fails on ("consumed before assembly" at 64 KiB) fails
    // harder the faster the backend, so a faster host loses it on more of
    // them. That lands in `parallel-vs-sequenced`, the family with the least
    // caption headroom, so a wrap here is the difference between a chart and
    // a refusal.
    let failing = |backend: &str| {
        format!(
            r#"{{
              "backend": "{backend}", "representative": true,
              "results": [{}],
              "failures": [{{
                "flow": "consume_parallel", "mode": "parallel", "payload_bytes": 64,
                "tier": "moderate", "messages": 150000, "consumers": 8,
                "handler": "zero (no-op)", "method": "drain", "error": "timeout after 60s"
              }}],
              "unsupported": []
            }}"#,
            scenario("consume_parallel", "parallel", 64, 1, 9_000.0)
        )
    };
    let runs = [
        "inmemory",
        "kafka",
        "nats",
        "nats-core",
        "rabbitmq",
        "redis",
        "sqs",
    ]
    .map(failing)
    .join(",");
    let doc = parse(&document(&runs));

    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");

    assert!(
        svg.contains(
            "inmemory, kafka, nats, nats-core, rabbitmq, redis, sqs: 1 cell in this slice \
             failed — absent, not zero; see failures[]"
        ),
        "the grouped note must stay on one line with every backend named"
    );
}

// ── Family 3 slices plain consume flows at their own worker counts ──────────

#[test]
fn a_consumer_group_row_never_feeds_the_parallel_bar() {
    // consumer_group rows share mode "parallel", but a coordinated group is a
    // different subscription topology — its (often higher) throughput must
    // not stand in for plain consume.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{},{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 30_000.0),
        scenario("consumer_group", "parallel", 64, 1, 7_654_321.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    for magnitude in ["7654321", "7.7M", "7.65M", "8.6M"] {
        assert!(
            !svg.contains(magnitude),
            "the consumer_group magnitude reached the ordering chart: {magnitude}"
        );
    }
}

#[test]
fn the_fifo_bar_uses_the_mode_pinned_worker_count() {
    // The fifo driver pins its workers to the shard count, so its rows carry
    // consumers=8 even in a 1-consumer sweep. Requiring the global slice
    // count would erase the sequenced bar — the one this chart exists for.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{},{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 30_000.0),
        scenario("consume_fifo", "fifo", 64, 8, 4_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    assert!(
        svg.contains("measured at 8 workers"),
        "a non-1 worker count must be stated on the chart"
    );
    assert!(
        !svg.contains("kafka / sequenced (fifo): no measurement"),
        "the fifo bar was dropped despite being measured"
    );
}

// ── The caption block cannot swallow the chart ──────────────────────────────

#[test]
fn a_pathological_caption_block_is_a_loud_error_not_a_garbage_chart() {
    // Enough long notes would push the footer over the title band and leave
    // the plot a negative-height region rendered as garbage.
    let filler = "x".repeat(400);
    let runs: Vec<String> = (0..8)
        .map(|i| {
            format!(
                r#"{{
                  "backend": "backend{i}", "representative": true,
                  "results": [], "failures": [],
                  "unsupported": [
                    {{ "flow": "publish_single", "reason": "{filler}-a{i}" }},
                    {{ "flow": "publish_batch", "reason": "{filler}-b{i}" }},
                    {{ "flow": "consume_parallel", "reason": "{filler}-c{i}" }},
                    {{ "flow": "consume_fifo", "reason": "{filler}-d{i}" }},
                    {{ "flow": "consume_batch", "reason": "{filler}-e{i}" }},
                    {{ "flow": "consumer_group", "reason": "{filler}-f{i}" }},
                    {{ "flow": "supervisor", "reason": "{filler}-g{i}" }},
                    {{ "flow": "broadcast", "reason": "{filler}-h{i}" }},
                    {{ "flow": "dlq_drain", "reason": "{filler}-i{i}" }}
                  ]
                }}"#
            )
        })
        .collect();
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        runs.join(",")
    )));
    match chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light) {
        Err(ChartError::Render(msg)) => {
            assert!(msg.contains("leaves no room"), "wrong error: {msg}");
            // The chart step runs after the whole measurement sequence, so the
            // refusal has to say which of eleven charts refused and what it had
            // to spend — otherwise trimming the caption starts with a search.
            assert!(
                msg.contains("Parallel vs sequenced consume"),
                "the refusal must name the chart: {msg}"
            );
            assert!(
                msg.contains("budget is") && msg.contains("lines"),
                "the refusal must name the budget it went over: {msg}"
            );
        }
        Ok(_) => panic!("a caption block taller than the canvas rendered a chart"),
        other => panic!("expected a Render refusal, got {other:?}"),
    }
}

// ── One palette, enough colours ──────────────────────────────────────────────

#[test]
fn the_shared_palette_covers_every_fixed_series_list() {
    // Series colours index into each mode's fixed palette; if a family's
    // series list outgrows it, palette_colour wraps deterministically rather
    // than silently reusing the first hue — but the fixed lists should
    // simply fit, with two slots spare for backends this file predates.
    for mode in Mode::ALL {
        assert!(mode.series().len() >= 3, "families 3/4 use three series");
        assert!(
            mode.series().len() >= 7,
            "the backend legend uses seven colours"
        );
        assert_eq!(
            mode.series().len(),
            8,
            "one overflow slot beyond the seven fixed backends"
        );
    }
}

// ── Round-3 guards: duplicates, provenance, ordering, partial writes ────────

#[test]
fn a_duplicate_backend_key_is_rejected() {
    // Two runs sharing a key would overwrite each other in the line families
    // and render side by side in the bar families — one document, mutually
    // contradictory charts.
    let dup = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 5_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), dup)));
    match chartgen::validate(&doc) {
        Err(ChartError::DuplicateBackendRun { backend }) => assert_eq!(backend, "inmemory"),
        other => panic!("expected DuplicateBackendRun, got {other:?}"),
    }
}

#[test]
fn an_empty_run_with_recorded_failures_is_not_silent() {
    // A run that measured nothing but recorded why is a loud failure, not a
    // silent one: rule 5 must not refuse the harness's own legitimate output
    // for a sweep where every attempted cell errored.
    let failed = r#"{
      "backend": "kafka", "representative": true,
      "results": [],
      "failures": [{
        "flow": "consume_parallel", "mode": "parallel", "payload_bytes": 64,
        "tier": "moderate", "messages": 150000, "consumers": 1,
        "handler": "zero (no-op)", "method": "drain", "error": "broker never became ready"
      }],
      "unsupported": []
    }"#;
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), failed)));
    chartgen::validate(&doc).expect("a loudly-failed run must validate");
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    assert!(
        svg.contains("kafka: 1 cell in this slice failed to run"),
        "the failed cell must surface in the caption"
    );
}

#[test]
fn empty_provenance_fields_are_rejected() {
    // A blank generated_at would render 'Generated  — shove …' — an undated
    // chart, the exact problem the provenance rule exists to fix.
    let raw = document(&inmemory_run(true)).replace(
        r#""generated_at": "2026-08-31T22:10:30Z","#,
        r#""generated_at": " ","#,
    );
    match chartgen::validate(&parse(&raw)) {
        Err(ChartError::MissingProvenance { what }) => assert_eq!(what, "generated_at"),
        other => panic!("expected MissingProvenance, got {other:?}"),
    }
}

#[test]
fn the_latency_family_publishes_a_refusal_panel_not_bars() {
    // The v4 dispatch percentiles are queue residency under a saturated
    // drain (and not even that on every backend); publishing them as
    // comparable per-backend latency bars would be a false chart. The family
    // renders a provenanced refusal panel instead until the harness measures
    // under matched load.
    let svg = chartgen::render_to_string(
        &parse(&document(&inmemory_run(true))),
        Family::DispatchLatency,
        Mode::Light,
    )
    .expect("the panel should render");
    assert!(
        svg.contains("no publishable dispatch-latency measurement"),
        "the panel must state the refusal on its face"
    );
    assert!(
        svg.contains("queue"),
        "the caption must say what the field actually measures"
    );
    // The only rects a refusal panel may carry are the painted surface and
    // the border ring — both canvas-sized. Any other rect is a bar drawn
    // from the unpublishable field.
    let (full_size, total) = full_size_rects(&svg);
    assert_eq!(
        full_size, total,
        "no bars may be drawn from the unpublishable field"
    );
}

#[test]
fn a_negative_throughput_row_is_rejected() {
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, -1200.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("throughput"), "wrong invariant named: {what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn generate_writes_nothing_when_a_late_family_refuses() {
    // Render-stage refusals (here: no in-process run) fire after validate()
    // passes; a partial write would leave the chart directory a mix of fresh
    // and stale files — worse than none.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 5_000.0)
    );
    let doc = parse(&document(&run));
    let out = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("chartgen-partial-{}", std::process::id()));
    std::fs::create_dir_all(&out).expect("create out dir");
    match chartgen::generate(&doc, &out) {
        Err(ChartError::MissingInProcessRun) => {}
        other => panic!("expected MissingInProcessRun, got {other:?}"),
    }
    let leftovers: Vec<_> = std::fs::read_dir(&out)
        .expect("read out dir")
        .filter_map(Result::ok)
        .map(|e| e.file_name())
        .collect();
    std::fs::remove_dir_all(&out).ok();
    assert!(
        leftovers.is_empty(),
        "generate() left partial output behind: {leftovers:?}"
    );
}

#[test]
fn a_single_series_shape_only_chart_still_shows_the_shape() {
    // Family 5 has one bar per group; scaling each shape-only group to its
    // own peak would render every bar at full height — a flat line
    // regardless of the data. The shape must survive across groups.
    let rows = format!(
        "{},{}",
        scenario("publish_single", "parallel", 64, 1, 1_000_000.0),
        scenario("publish_batch", "batch", 64, 1, 10_000.0)
    );
    let run = format!(
        r#"{{
          "backend": "inmemory",
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "representative": false,
          "results": [{rows}], "failures": [], "unsupported": []
        }}"#
    );
    let svg = chartgen::render_to_string(
        &parse(&document(&run)),
        Family::FrameworkOverhead,
        Mode::Light,
    )
    .expect("chart should render");
    let heights: std::collections::BTreeSet<String> = svg
        .lines()
        .filter(|l| l.contains("<rect") && l.contains("opacity"))
        .filter_map(|l| {
            l.split("height=\"")
                .nth(1)
                .and_then(|r| r.split('\"').next())
                .map(str::to_string)
        })
        .collect();
    assert!(
        heights.len() >= 2,
        "the two bars (100x apart in ns/msg) rendered at identical heights: {heights:?}"
    );
}

#[test]
fn the_legend_never_leaves_the_canvas() {
    // The widest legend this document shape can still produce: the six
    // remaining fixed backends as shape-only runs (each label carries the
    // "(shape only)" suffix) plus the overflow slot taken by a long-named
    // unknown backend — a second unknown is refused, so this IS the worst
    // case. Every entry must stay inside the 960px viewBox or a plotted
    // series has no legible label.
    let backends = ["kafka", "nats", "nats-core", "rabbitmq", "redis", "sqs"];
    let mut runs: Vec<String> = backends
        .iter()
        .map(|b| {
            format!(
                r#"{{
                  "backend": "{b}", "representative": false,
                  "broker": {{ "name": "LocalStack", "version": "3", "deployment": "docker" }},
                  "results": [{}], "failures": [], "unsupported": []
                }}"#,
                scenario("consume_parallel", "parallel", 64, 1, 5_000.0)
            )
        })
        .collect();
    let b = "foxtrot-backend-name";
    runs.push(format!(
        r#"{{
          "backend": "{b}", "representative": false,
          "broker": {{ "name": "LocalStack", "version": "3", "deployment": "docker" }},
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 5_000.0)
    ));
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        runs.join(",")
    )));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    for (x, _, _, content) in texts(&svg) {
        assert!(
            x < 960.0,
            "a text element starts beyond the canvas edge (x={x}): {content}"
        );
    }
}

#[test]
fn an_unbreakable_token_in_a_reason_is_split_not_overflowed() {
    let url = format!("https://example.com/{}", "a".repeat(200));
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [],
          "unsupported": [{{ "flow": "consume_fifo", "reason": "tracked at {url}" }}]
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 5_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    for (_, _, _, content) in texts(&svg) {
        assert!(
            content.chars().count() <= 120,
            "a caption line was not wrapped ({} chars): {content}",
            content.chars().count()
        );
    }
}

// ── Round-5 guards ───────────────────────────────────────────────────────────

#[test]
fn the_document_level_failure_count_reaches_every_caption() {
    // Failures in flows no family charts (the committed broadcast timeouts)
    // must not be invisible on every published artifact.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}],
          "failures": [{{
            "flow": "broadcast", "mode": "parallel", "payload_bytes": 65536,
            "tier": "moderate", "messages": 5000, "consumers": 8,
            "handler": "zero (no-op)", "error": "timeout after 60s"
          }}],
          "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 9_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    for (family, svg) in render_all(&doc) {
        assert!(
            svg.contains("1 recorded failure(s) in the dataset"),
            "{family:?} hides the document-level failure count"
        );
    }
}

#[test]
fn an_unsupported_entry_without_a_reason_is_rejected() {
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [],
          "unsupported": [{{ "flow": "consume_batch", "reason": "  " }}]
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 9_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("without a reason"), "{what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn a_flow_both_measured_and_declared_unsupported_is_rejected() {
    // A document contradicting itself would render the bar while the
    // declaration silently vanished.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [],
          "unsupported": [{{ "flow": "consume_parallel", "reason": "declared and measured" }}]
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 9_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("carries measured rows"), "{what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn a_line_never_bridges_a_category_with_no_publishable_value() {
    // kafka has framework rows at 64 B and 64 KiB and a setup-bound 1 KiB
    // between them: a single polyline would assert an interpolated value at
    // exactly the withheld category.
    let rows = format!(
        "{},{},{}",
        scenario("consume_parallel", "parallel", 64, 1, 50_000.0),
        scenario_with_window(
            "consume_parallel",
            "parallel",
            1024,
            1,
            57_800.0,
            "setup_bound",
            0.57
        ),
        scenario("consume_parallel", "parallel", 65536, 1, 8_000.0)
    );
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{rows}], "failures": [], "unsupported": []
        }}"#
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsPayload, Mode::Light)
        .expect("chart should render");
    // Three categories sit ~316px apart; a segment bridging the withheld
    // middle category spans two steps (~630px). No polyline segment may span
    // more than one category step.
    for chunk in svg.split("<polyline").skip(1) {
        let Some(points) = chunk
            .split("points=\"")
            .nth(1)
            .and_then(|r| r.split('\"').next())
        else {
            continue;
        };
        let xs: Vec<f64> = points
            .split_whitespace()
            .filter_map(|p| p.split(',').next())
            .filter_map(|x| x.parse().ok())
            .collect();
        for pair in xs.windows(2) {
            assert!(
                (pair[1] - pair[0]).abs() < 400.0,
                "a polyline segment bridges a withheld category: {points}"
            );
        }
    }
    assert!(
        svg.contains("kafka: partial") && svg.contains("window under 1 s") && svg.contains("1 KiB"),
        "the withheld cell must still be named in the caption"
    );
}

#[test]
fn a_subnormal_throughput_cannot_render_a_corrupt_overhead_chart() {
    // 1e9 / 1e-300 = +inf: an infinite axis maps every coordinate to NaN and
    // plotters completes the render — a clean-exiting corrupt SVG.
    let raw = document(&inmemory_run(true)).replace(
        r#""throughput_msg_per_sec": 50000"#,
        r#""throughput_msg_per_sec": 1e-300"#,
    );
    let doc = parse(&raw);
    if chartgen::validate(&doc).is_err() {
        // Fine too — rejected before any render.
        return;
    }
    for family in Family::ALL {
        if let Ok(svg) = chartgen::render_to_string(&doc, family, Mode::Light) {
            assert!(
                !svg.contains("NaN"),
                "{family:?} rendered NaN coordinates from a subnormal throughput"
            );
        }
    }
}

// ── Round-6 guards ───────────────────────────────────────────────────────────

#[test]
fn a_zero_batch_knob_is_rejected() {
    // The writer's builders assert > 0, so a zero knob is a corrupt row that
    // would caption "up to 0 messages per batch".
    let zeroed = scenario("consume_batch", "batch", 64, 1, 1_000.0)
        .replace(r#""max_batch_size": 500"#, r#""max_batch_size": 0"#);
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{zeroed}], "failures": [], "unsupported": []
        }}"#
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("batch knob is zero"), "{what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn a_framework_row_without_a_setup_window_is_rejected() {
    // The barrier always records what it excluded; framework with no
    // setup_secs is a row the harness cannot produce.
    let raw = document(&inmemory_run(true)).replace(r#""setup_secs": 0.4,"#, "");
    let doc = parse(&raw);
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("no recorded setup window"), "{what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn a_shape_only_group_cannot_launder_a_non_finite_bar() {
    // The finiteness guard must cover shape-only groups too: their values
    // feed the scaling peak, and inf/inf renders NaN geometry.
    let raw = document(&inmemory_run(false)).replace(
        r#""throughput_msg_per_sec": 50000"#,
        r#""throughput_msg_per_sec": 1e-300"#,
    );
    let doc = parse(&raw);
    if chartgen::validate(&doc).is_err() {
        return;
    }
    for family in Family::ALL {
        if let Ok(svg) = chartgen::render_to_string(&doc, family, Mode::Light) {
            assert!(
                !svg.contains("NaN"),
                "{family:?} rendered NaN coordinates from a subnormal throughput"
            );
        }
    }
}

#[test]
fn family3_compares_modes_at_a_shared_worker_count() {
    // parallel measured at 1 and 8 workers, fifo only at 8: the bars must
    // both come from the 8-worker cells — a 1-worker parallel bar against an
    // 8-worker fifo bar inverted the ordering-cost story.
    let rows = format!(
        "{},{},{}",
        scenario("consume_parallel", "parallel", 64, 1, 33_333.0),
        scenario("consume_parallel", "parallel", 64, 8, 88_888.0),
        scenario_with_cost("consume_fifo", "fifo", 64, 8, 44_444.0, "setup_bound")
    );
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{rows}], "failures": [], "unsupported": []
        }}"#
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    assert!(
        !svg.contains("33.3k") && !svg.contains("33333"),
        "the 1-worker parallel magnitude must not be charted when 8 is the shared count"
    );
    assert!(
        svg.contains("measured at 8 workers"),
        "the shared non-1 worker count must be stated"
    );
}

#[test]
fn the_lockfile_carries_no_font_stack() {
    // Byte-determinism rests on plotters resolving without `ttf`: text
    // extents would otherwise come from host fonts and every label
    // coordinate would move between machines. Feature unification (e.g. a
    // criterion bump) could re-enable it without any diff in our Cargo.toml,
    // so pin the resolved graph, not the declaration.
    let lock = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.lock"),
    )
    .expect("read Cargo.lock");
    for font_dep in ["ttf-parser", "font-kit", "ab_glyph", "rusttype"] {
        assert!(
            !lock.contains(&format!("name = \"{font_dep}\"")),
            "Cargo.lock resolves {font_dep}: plotters' ttf feature got re-enabled \
             and rendered text extents are now host-dependent"
        );
    }
}

// ── The withholding marker ──────────────────────────────────────────────────

/// `row` with a comparability marker stamped on it, asserting the stamp took:
/// a fixture that silently failed to take would assert against the *unmarked*
/// behaviour and pass for the wrong reason.
fn host_bounded(row: &str, kind: &str) -> String {
    let marked = row.replace(
        r#""handler_cost": "framework","#,
        &format!(r#""handler_cost": "framework", "comparability": "{kind}","#),
    );
    assert_ne!(marked, row, "the comparability stamp did not take");
    marked
}

/// A one-backend run carrying a single 64 B batch drain — the shape
/// `a_published_batch_bar_names_its_knobs` publishes.
fn batch_run_json(backend: &str, row: String) -> String {
    format!(
        r#"{{
          "backend": "{backend}", "representative": true,
          "results": [{row}], "failures": [], "unsupported": []
        }}"#
    )
}

/// The same run with its one cell *withheld* rather than published: the cell
/// leaves `results[]` entirely, which is what makes the withholding bind on a
/// reader that has never heard of the marker.
fn batch_run_withheld_json(backend: &str, row: String) -> String {
    format!(
        r#"{{
          "backend": "{backend}", "representative": true,
          "results": [], "failures": [], "unsupported": [],
          "withheld": [{row}]
        }}"#
    )
}

#[test]
fn a_host_bounded_row_is_withheld_from_the_ordering_chart_and_said_to_be() {
    // The A and B arms differ in one key. A marked row is measured, honest
    // and internally consistent — every other guard passes it — but its rate
    // is the measuring host's rather than the backend's, so no chart may
    // publish it. Withholding it silently would be the worse failure: an
    // absent bar reads as a gap, which says a measurement was never made.
    let row = scenario("consume_batch", "batch", 64, 1, 80_000.0);
    let published = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        batch_run_json("kafka", row.clone())
    )));
    let withheld = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        batch_run_withheld_json("kafka", host_bounded(&row, "host_clock_floor"))
    )));

    let svg_published =
        chartgen::render_to_string(&published, Family::ParallelVsSequenced, Mode::Light)
            .expect("the unmarked control should render");
    let svg_withheld =
        chartgen::render_to_string(&withheld, Family::ParallelVsSequenced, Mode::Light)
            .expect("a marked row is a valid row, so the chart still renders");

    // The knob caption is stated by a *published* batch bar and by nothing
    // else, so it is the one string that tracks the bar itself.
    assert!(
        svg_published.contains("up to 500 messages or 200 ms per batch"),
        "the control's batch bar must publish"
    );
    assert!(
        !svg_withheld.contains("up to 500 messages or 200 ms per batch"),
        "a host-bounded row must not reach the ordering chart's batch bar"
    );
    assert!(
        svg_withheld.contains("the host rather than the backend bounded the rate"),
        "the withheld cell must name its cause instead of reading as a gap"
    );
    // Other cells of this six-cell chart are legitimately gaps, so the test
    // is that withholding this one added *no* gap: same gap count in both
    // arms, with the withheld cell's own explanation on top.
    let gaps = |svg: &str| svg.matches("a gap, not a").count();
    assert_eq!(
        gaps(&svg_withheld),
        gaps(&svg_published),
        "the withheld cell was captioned as a gap — it was measured"
    );
}

#[test]
fn a_comparability_marker_outside_the_closed_set_is_refused() {
    // The failure mode this guards is silence: an unknown marker that fell
    // through `is_comparable` would publish the number it was added to
    // withhold, and the document would look like it had withheld it.
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        batch_run_withheld_json(
            "kafka",
            host_bounded(
                &scenario("consume_batch", "batch", 64, 1, 80_000.0),
                "clocked_down",
            ),
        )
    )));
    let err = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect_err("an unknown marker is refused");
    assert!(
        err.to_string().contains("not a comparability marker"),
        "wrong refusal: {err}"
    );
}

#[test]
fn a_marker_on_a_published_row_is_refused_because_an_old_reader_ignores_it() {
    // The defect this rule exists for, and the reason the marker alone was
    // not enough. Neither this generator's `Document` nor the harness's
    // results struct denies unknown fields, so a reader built before the
    // marker existed parses a marked `results[]` row and publishes its rate
    // exactly as it did before — the disclaimer is invisible to precisely the
    // readers it needed to reach. A withheld cell therefore leaves
    // `results[]`, and a marker left behind on a published row is refused
    // rather than honoured.
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        batch_run_json(
            "kafka",
            host_bounded(
                &scenario("consume_batch", "batch", 64, 1, 80_000.0),
                "host_clock_floor",
            ),
        )
    )));
    let err = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect_err("a marked row in results[] is refused");
    assert!(
        err.to_string().contains("belongs in `withheld[]`"),
        "wrong refusal: {err}"
    );
}

#[test]
fn a_cell_cannot_be_published_and_withheld_at_once() {
    // The `results[]` copy charts, so the document would publish exactly the
    // number its `withheld[]` copy disclaims — and caption the cell as
    // withheld while its bar stood on the chart.
    let row = scenario("consume_batch", "batch", 64, 1, 80_000.0);
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{row}], "failures": [], "unsupported": [],
          "withheld": [{}]
        }}"#,
        host_bounded(&row, "host_clock_floor")
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let err = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect_err("a cell published and withheld at once is refused");
    assert!(
        err.to_string().contains("withheld and also published"),
        "wrong refusal: {err}"
    );
}

#[test]
fn a_withheld_cell_without_a_cause_is_refused() {
    // Withholding without saying why is the failure mode the closed set
    // exists to prevent, one step earlier: the cell vanishes from every axis
    // and the caption cannot name a reason for it.
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        batch_run_withheld_json("kafka", scenario("consume_batch", "batch", 64, 1, 80_000.0))
    )));
    let err = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect_err("a withheld cell with no marker is refused");
    assert!(
        err.to_string().contains("carries no comparability marker"),
        "wrong refusal: {err}"
    );
}

#[test]
fn the_committed_document_withholds_exactly_the_rows_the_runbook_names() {
    // The marker is hand-added against evidence, and the evidence names two
    // cells. This is the staleness guard on that pairing: a re-measure drops
    // the marker (the harness never writes it), and a marker that survived
    // onto a row the runbook does not explain — or a third cell quietly
    // acquiring one — fails here rather than in a reader's comparison.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let doc = chartgen::load(&path).expect("the committed results document should load");

    let marked: Vec<(String, String, u64, u32, String)> = doc
        .runs
        .iter()
        .flat_map(|run| {
            run.withheld.iter().map(move |r| {
                (
                    run.backend.clone(),
                    r.flow.clone(),
                    r.payload_bytes,
                    r.consumers,
                    r.comparability.clone().unwrap_or_default(),
                )
            })
        })
        .collect();

    assert_eq!(
        marked,
        vec![
            (
                "redis".to_string(),
                "consume_batch".to_string(),
                64,
                1,
                "host_clock_floor".to_string()
            ),
            (
                "redis".to_string(),
                "consume_batch".to_string(),
                1024,
                1,
                "host_clock_floor".to_string()
            ),
        ],
        "the marked cells are not the ones benches/README.md accounts for"
    );
}

#[test]
fn a_reader_that_knows_only_results_finds_no_row_for_a_withheld_cell() {
    // The property the marker could not deliver, asserted against the real
    // artifact rather than a fixture. A reader built before any of this —
    // one that parses `results[]`, ignores fields it does not know, and
    // derives a batch-vs-parallel ratio — must come away with *no* number for
    // the two host-bounded cells, not with the disclaimed one. Modelled the
    // way such a reader actually behaves: raw JSON, `results[]` only, no
    // knowledge of `withheld[]` or `comparability`.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");
    let doc: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");

    // The drain specifically: it is the throughput ceiling the charts publish
    // and the row a batch-vs-parallel ratio is taken from. The same cell also
    // carries offered-load rungs, whose rates are the harness's own producer
    // and were never the disclaimed number.
    let drain_rate =
        |backend: &str, flow: &str, mode: &str, payload: u64, consumers: u64| -> Option<f64> {
            doc["runs"]
                .as_array()?
                .iter()
                .find(|r| r["backend"] == backend)?["results"]
                .as_array()?
                .iter()
                .find(|r| {
                    r["flow"] == flow
                        && r["payload_bytes"] == payload
                        && r["consumers"] == consumers
                        && r["mode"] == mode
                        && r["method"] == "drain"
                })
                .and_then(|r| r["throughput_msg_per_sec"].as_f64())
        };

    for payload in [64, 1024] {
        assert_eq!(
            drain_rate("redis", "consume_batch", "batch", payload, 1),
            None,
            "an old reader can still read the {payload} B single-consumer batch drain out of \
             results[], so it will still derive the ratio the document disclaims"
        );
        // The denominator of that ratio is untouched — it is a real result.
        // Asserting it stayed is what makes the assertion above specific:
        // a document that lost both sides would pass a one-sided check while
        // having deleted a published number.
        assert!(
            drain_rate("redis", "consume_parallel", "parallel", payload, 1).is_some(),
            "the {payload} B single-consumer parallel drain is publishable and must remain"
        );
    }
    // The control: withholding removed those two cells and nothing else. A
    // reader that lost the whole flow would be a different bug wearing the
    // same green.
    assert!(
        drain_rate("redis", "consume_batch", "batch", 64, 8).is_some(),
        "the eight-consumer batch drain is publishable and must still be readable"
    );
}

#[test]
fn a_withheld_baseline_leaves_no_derived_scaling_value_behind() {
    // Relocating a row withholds the measurement. It does not, by itself,
    // withhold what was *computed* from it — and `scaling_efficiency` is
    // computed from exactly the row that moved: each family's throughput over
    // its one-consumer row. The 64 B / 2c row published 5.490446860977596,
    // which is 726,872 / 132,388 — the withheld number in quotient form. A
    // reader that correctly finds no 1c row could still present a conclusion
    // derived from the 1c row, which is the same failure as publishing it.
    //
    // Asserted against the real artifact, in the three ways it can go wrong.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");
    let doc: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");

    let rows = |backend: &str, flow: &str| -> Vec<serde_json::Value> {
        doc["runs"]
            .as_array()
            .expect("runs")
            .iter()
            .find(|r| r["backend"] == backend)
            .expect("the backend is in the document")["results"]
            .as_array()
            .expect("results")
            .iter()
            .filter(|r| r["flow"] == flow && r["method"] == "drain")
            .cloned()
            .collect()
    };

    // 1. Every row whose baseline is withheld publishes `null`, not a number.
    for row in rows("redis", "consume_batch") {
        let payload = row["payload_bytes"].as_u64().expect("payload_bytes");
        if payload != 64 && payload != 1024 {
            continue;
        }
        assert!(
            row["scaling_efficiency"].is_null(),
            "redis consume_batch at {payload} B / {} consumer(s) still publishes a scaling \
             value derived from the withheld one-consumer drain: {}",
            row["consumers"],
            row["scaling_efficiency"]
        );
    }

    // 2. The control. Withholding removed the derivations of two families and
    //    nothing else — a document that nulled the field everywhere would pass
    //    a one-sided check while having deleted publishable conclusions.
    let parallel = rows("redis", "consume_parallel");
    assert!(
        !parallel.is_empty() && parallel.iter().all(|r| r["scaling_efficiency"].is_number()),
        "redis consume_parallel baselines are published, so every row of it must still carry \
         its scaling value"
    );

    // 3. And the refusal. A reader built against the `f64` this field used to
    //    be does not quietly default the nulled rows — it fails to parse them,
    //    which is the signal that its interpretation is obsolete. This is the
    //    property an ignorable additive field could not deliver.
    #[derive(Debug, serde::Deserialize)]
    struct OldReaderRow {
        #[allow(dead_code)]
        scaling_efficiency: f64,
    }
    let withheld_baseline_row = rows("redis", "consume_batch")
        .into_iter()
        .find(|r| r["payload_bytes"] == 64 && r["consumers"] == 2)
        .expect("the 64 B / 2c batch drain is in the document");
    serde_json::from_value::<OldReaderRow>(withheld_baseline_row)
        .expect_err("a reader typed against the old f64 contract must refuse a nulled row");
    // The same reader still parses a row the document does not disclaim.
    let publishable_row = rows("redis", "consume_parallel")
        .into_iter()
        .find(|r| r["payload_bytes"] == 64 && r["consumers"] == 2)
        .expect("the 64 B / 2c parallel drain is in the document");
    serde_json::from_value::<OldReaderRow>(publishable_row)
        .expect("the refusal must be specific to the disclaimed rows, not the whole document");
}

#[test]
fn the_committed_documents_only_v6_deviation_is_the_withheld_derivations() {
    // The committed document declares v6 and is not a v6 document: the v6
    // contract typed `scaling_efficiency` `f64`, and six of its rows null it.
    // The declaration is kept because on this artifact the version field is a
    // producer interlock rather than a description — see the `schema_version`
    // paragraph in `benches/README.md` and, for the interlock itself,
    // `the_committed_document_is_one_no_v7_producer_could_have_written`.
    //
    // What a declaration cannot describe has to be bounded instead, which is
    // what this pins: the deviation's *extent*, against the real artifact. A
    // seventh null — a later withholding, a bug in `compute_scaling`, a hand
    // edit — would otherwise arrive under a label that gives a reader no
    // reason to expect it. The read rule the runbook states is only worth
    // stating if it stays true of every row, so it is asserted over the whole
    // document rather than over the one backend that motivated it.
    //
    // Expires with the deviation: the six-backend re-measure withholds
    // nothing, so every row carries a number again, this fails, and the
    // runbook section it pins is rewritten with it.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");
    let doc: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
    assert_eq!(
        doc["schema_version"], 6,
        "the committed document is no longer v6 — this test's premise, and the runbook \
         section it pins, both need revisiting"
    );

    // Every row the document publishes, in one list, so the assertion below is
    // document-wide and not scoped to the backend that motivated it.
    let runs = doc["runs"].as_array().expect("runs");
    let mut nulled: Vec<(String, &serde_json::Value)> = Vec::new();
    let mut numbered = 0usize;
    for run in runs {
        let backend = run["backend"].as_str().expect("backend").to_string();
        for row in run["results"]
            .as_array()
            .expect("results")
            .iter()
            .chain(run["withheld"].as_array().into_iter().flatten())
        {
            match &row["scaling_efficiency"] {
                serde_json::Value::Null => nulled.push((backend.clone(), row)),
                serde_json::Value::Number(_) => numbered += 1,
                other => {
                    panic!("{backend}: scaling_efficiency is neither null nor a number: {other}")
                }
            }
        }
    }
    assert!(
        numbered > 0,
        "a document that published no scaling value anywhere would pass every check below \
         while having deleted the conclusions this field exists for"
    );

    // The deviation, cell by cell: Redis `consume_batch` drains at the two
    // payloads whose one-consumer drain the host clocked down, at every
    // consumer count above one. Nowhere else, on no other backend or flow.
    let expected: Vec<(u64, u64)> = [64u64, 1024]
        .into_iter()
        .flat_map(|payload| [2u64, 4, 8].into_iter().map(move |c| (payload, c)))
        .collect();
    let mut found: Vec<(u64, u64)> = Vec::new();
    for (backend, row) in &nulled {
        assert_eq!(
            (backend.as_str(), &row["flow"], &row["method"]),
            (
                "redis",
                &serde_json::json!("consume_batch"),
                &serde_json::json!("drain")
            ),
            "a null scaling value outside the withheld Redis batch drains: {row}"
        );
        found.push((
            row["payload_bytes"].as_u64().expect("payload_bytes"),
            row["consumers"].as_u64().expect("consumers"),
        ));
    }
    found.sort_unstable();
    let mut want = expected.clone();
    want.sort_unstable();
    assert_eq!(
        found, want,
        "the set of rows nulling `scaling_efficiency` moved; the runbook's read rule names \
         exactly these cells"
    );

    // And each one is null *because* its baseline is withheld — the rule the
    // runbook states, not merely the count. The one-consumer row of each
    // family is absent from `results[]` and present in `withheld[]` under its
    // stated cause; `validate_run` enforces the same pairing on the way in,
    // and this asserts it held on the way out.
    let redis = runs
        .iter()
        .find(|r| r["backend"] == "redis")
        .expect("the redis run is in the document");
    for (payload, _) in &expected {
        let baseline = |key: &str| {
            redis[key]
                .as_array()
                .map(|rows| {
                    rows.iter()
                        .filter(|r| {
                            r["flow"] == "consume_batch"
                                && r["method"] == "drain"
                                && r["consumers"] == 1
                                && r["payload_bytes"] == *payload
                        })
                        .count()
                })
                .unwrap_or(0)
        };
        assert_eq!(
            baseline("results"),
            0,
            "the {payload} B one-consumer batch drain is published, so nulling its family's \
             derivations claims a withholding the document never declared"
        );
        assert_eq!(
            baseline("withheld"),
            1,
            "the {payload} B one-consumer batch drain is not in `withheld[]`, so nothing \
             explains why its family's derivations are null"
        );
    }
}

#[test]
fn the_committed_document_declares_the_deviation_it_carries() {
    // The extent test above bounds the deviation; this one is about whether
    // the *artifact* says so. `schema_version: 6` is a producer interlock on
    // this file and not a description of its field contract, which left the
    // file's only self-description saying something untrue of it, with the
    // correction living in `benches/README.md` — where a reader holding the
    // JSON has no reason to look. `document_contract` is that correction moved
    // into the document: a contract of its own, versioned separately so the
    // interlock is untouched, and closed and checked so it cannot be misspelt
    // into silence.
    //
    // Expires with the deviation: a re-measure that withholds nothing nulls
    // nothing, `validate` then refuses a declaration no row exhibits, and the
    // key comes out with the nulls.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");
    let doc: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");

    assert_eq!(
        doc["document_contract"],
        serde_json::json!({
            "version": 1,
            "deviations": ["nullable_scaling_efficiency"],
        }),
        "the committed document does not declare, in the document, the contract it conforms \
         to where the version it advertises does not describe it"
    );
    // Declared next to the version it qualifies, not buried among the rows: a
    // reader that refuses the file at the first null has to be able to find
    // the reason in what it already parsed.
    let head = raw
        .split_once("\"generated_at\"")
        .expect("the provenance block opens the document")
        .0;
    assert!(
        head.contains("\"schema_version\"") && head.contains("\"document_contract\""),
        "the contract declaration must sit in the provenance head beside the version it \
         qualifies"
    );

    // And it is held to the rows, on the real artifact, by the generator that
    // reads it — not only by this test.
    chartgen::load(&path).expect("the committed document must satisfy the declaration rule");
}

#[test]
fn a_document_that_nulls_a_derivation_without_declaring_it_is_refused() {
    // The half that makes the declaration worth reading. Strip the key from
    // the real artifact, change nothing else, and the generator must refuse:
    // an undeclared departure is the state this mechanism exists to end, and a
    // check that only ran on documents already declaring correctly would
    // enforce nothing.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");
    let mut value: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
    value
        .as_object_mut()
        .expect("document")
        .remove("document_contract")
        .expect("the committed document declares its contract");

    let doc = parse(&value.to_string());
    let err = chartgen::validate(&doc)
        .expect_err("a document that nulls a derivation and declares nothing must be refused");
    assert!(
        err.to_string()
            .contains("the rows exhibit `nullable_scaling_efficiency`"),
        "the refusal must name the undeclared deviation: {err}"
    );

    // The converse: fill the six nulls in and the *declaration* becomes the
    // false half. A key left behind by a re-measure describes a document that
    // no longer exists, and is refused with the same force.
    let mut value: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
    let mut filled = 0usize;
    for run in value["runs"].as_array_mut().expect("runs") {
        for row in run["results"].as_array_mut().expect("results") {
            if row["scaling_efficiency"].is_null() {
                row["scaling_efficiency"] = serde_json::json!(1.0);
                filled += 1;
            }
        }
    }
    assert_eq!(
        filled, 6,
        "the control must fill exactly the declared nulls"
    );
    let doc = parse(&value.to_string());
    let err = chartgen::validate(&doc)
        .expect_err("a declaration no row exhibits must be refused, not carried");
    assert!(
        err.to_string()
            .contains("declares `nullable_scaling_efficiency` but no row exhibits it"),
        "the refusal must name the stale declaration: {err}"
    );
}

#[test]
fn an_unknown_document_contract_is_refused_at_the_version_not_at_a_field() {
    // What the deviation *array* alone could never buy. A list of departure
    // names is unordered: a reader meeting a document produced under a later
    // contract has nothing to refuse at — it can only notice names it happens
    // not to recognise, and a contract that changes a field's meaning without
    // needing a new name leaves it nothing to notice at all.
    //
    // `document_contract.version` is the thing that can say *this file's field
    // contract is not one you know*, and it is checked where `schema_version`
    // is checked: in the probe, before the typed deserialisation. So the
    // refusal names the contract rather than whichever field serde trips on
    // first — which is the distinction between a version-gated rejection and a
    // data error.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");
    let mut value: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
    value["document_contract"]["version"] = serde_json::json!(2);

    let err = chartgen::parse_str(&value.to_string())
        .expect_err("a contract this generator does not know must be refused");
    assert!(
        err.to_string()
            .contains("unknown document_contract version 2"),
        "the refusal must name the contract, not a field: {err}"
    );

    // And it fires *before* the rows are typed: the same document with its
    // `runs` replaced by something that could never deserialise still refuses
    // for the contract. A check that ran after the typed parse would report
    // the wrong problem on every document it exists for.
    value["runs"] = serde_json::json!("not a run array");
    let err = chartgen::parse_str(&value.to_string())
        .expect_err("an unknown contract must refuse whatever else is wrong");
    assert!(
        err.to_string()
            .contains("unknown document_contract version 2"),
        "the contract gate must precede the typed deserialisation: {err}"
    );
}

#[test]
fn a_document_contract_that_disagrees_with_its_own_expansion_is_refused() {
    // The version and the deviation list say the same thing twice, on purpose:
    // the integer is what a reader keys on, the list is what a human reading
    // the artifact sees. Two statements of one fact are only worth carrying if
    // nothing can drift them apart, so the validator holds each to the other
    // and both to the rows.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");

    // An expansion emptied out while the version stays: the file would claim a
    // contract it no longer describes. (A *misspelt* or duplicated member is
    // refused one rule earlier, by the closed-set check the test below covers.)
    let mut value: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
    value["document_contract"]["deviations"] = serde_json::json!([]);
    let doc = parse(&value.to_string());
    let err = chartgen::validate(&doc)
        .expect_err("an expansion that contradicts its version must be refused, not carried")
        .to_string();
    assert!(
        err.contains("document_contract version 1 names"),
        "the refusal must name the contract the expansion contradicts: {err}"
    );

    // And the other direction: the rows stop exhibiting what the contract
    // names. Filling the six nulls in leaves version and expansion agreeing
    // with each other and both wrong about the document.
    let mut value: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
    for run in value["runs"].as_array_mut().expect("runs") {
        for row in run["results"].as_array_mut().expect("results") {
            if row["scaling_efficiency"].is_null() {
                row["scaling_efficiency"] = serde_json::json!(1.0);
            }
        }
    }
    let doc = parse(&value.to_string());
    let err = chartgen::validate(&doc)
        .expect_err("a contract no row exhibits must be refused, not carried")
        .to_string();
    assert!(
        err.contains("declares `nullable_scaling_efficiency` but no row exhibits it"),
        "the refusal must name the departure the rows no longer take: {err}"
    );
}

#[test]
fn a_misspelt_schema_deviation_is_refused_rather_than_ignored() {
    // The property `COMPARABILITY_KINDS` had to learn the hard way, applied to
    // the declaration: a member that fell out of every check would be
    // indistinguishable from no member, so a document would read as declaring
    // nothing while appearing to declare something — which is worse than the
    // undeclared state, because it looks handled.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");

    for spelling in [
        "nullable_scaling_efficency",
        "NULLABLE_SCALING_EFFICIENCY",
        "",
    ] {
        let mut value: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
        value["document_contract"]["deviations"] = serde_json::json!([spelling]);
        let doc = parse(&value.to_string());
        let err = chartgen::validate(&doc)
            .expect_err("a deviation outside the closed set must be refused, not dropped");
        assert!(
            err.to_string()
                .contains("document_contract.deviations names"),
            "`{spelling}` was refused for the wrong reason: {err}"
        );
    }

    // A duplicate is refused on the same footing: it is not a second
    // declaration, and accepting it would let the array carry a count that
    // means nothing.
    let mut value: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
    value["document_contract"]["deviations"] =
        serde_json::json!(["nullable_scaling_efficiency", "nullable_scaling_efficiency"]);
    let doc = parse(&value.to_string());
    chartgen::validate(&doc).expect_err("a repeated deviation must be refused");
}

#[test]
fn a_row_that_omits_the_derivation_entirely_exhibits_no_deviation() {
    // The distinction the double option exists for. A row with no
    // `scaling_efficiency` key is not a row that nulls it: absent is what
    // every fixture predating the field looks like, and what a future
    // contract that drops the field would look like. Collapsing the two would
    // make every such document demand a declaration for a deviation it does
    // not carry — and, worse, would let a real null hide behind the same
    // reading.
    let mut value: serde_json::Value =
        serde_json::from_str(&document(&inmemory_run(true))).expect("valid fixture JSON");
    let mut stripped = 0usize;
    for run in value["runs"].as_array_mut().expect("runs") {
        for row in run["results"].as_array_mut().expect("results") {
            if row
                .as_object_mut()
                .expect("row")
                .remove("scaling_efficiency")
                .is_some()
            {
                stripped += 1;
            }
        }
    }
    assert!(stripped > 0, "the fixture carried no key to strip");

    let doc = parse(&value.to_string());
    assert!(
        doc.runs
            .iter()
            .flat_map(|r| r.results.iter())
            .all(|r| r.scaling_efficiency.is_none()),
        "an absent key must read as absent, not as an explicit null"
    );
    assert!(
        doc.document_contract.is_none(),
        "the fixture is meant to declare nothing"
    );
    chartgen::validate(&doc)
        .expect("a keyless document deviates from nothing and so declares nothing");

    // The same document with one key present and null *does* exhibit it, so
    // the two readings are genuinely distinguished rather than both landing
    // on the permissive one.
    value["runs"][0]["results"][0]["scaling_efficiency"] = serde_json::Value::Null;
    let doc = parse(&value.to_string());
    assert_eq!(
        doc.runs[0].results[0].scaling_efficiency,
        Some(None),
        "an explicit null must be distinguishable from an absent key"
    );
    chartgen::validate(&doc).expect_err("one explicit null is a deviation and must be declared");
}

#[test]
fn a_v6_document_reader_clears_the_version_gate_and_then_keeps_no_row_at_all() {
    // The runbook states the cost of buying the refusal on the field rather
    // than on the declaration: serde types a document, not a cell, so a reader
    // built against the v6 `f64` contract clears the version gate this file
    // still advertises and then loses the whole file rather than the six rows
    // it must not read. That is a concession about an unversioned change, and
    // it was prose. Prose is the wrong place for it — it is the *consequence*
    // of the deviation, and the one thing a later edit could quietly soften
    // (drop the field instead of nulling it, and a v6 reader carrying
    // `#[serde(default)]` takes the file and publishes `0.0` for the withheld
    // families). So it is pinned against the real artifact instead.
    //
    // The reader modelled here is the *most permissive* v6 reader there can
    // be: it names only the field whose contract changed, ignores every other
    // key, and denies nothing. If even that one refuses, every real v6 reader
    // refuses, because each has at least this field typed `f64`.
    //
    // Both directions are asserted, because only the pair is discriminating.
    // The refusal alone could come from unrelated shape drift; the control
    // fills in exactly those six nulls, touches nothing else, and shows the
    // same reader then takes the entire document — every row of all six
    // backends, `dlq_drain` rows included. Nullability is therefore the whole
    // of what a v6 reader cannot take from this file, which is also why
    // relabelling these bytes v7 was never the repair: the rows the version
    // field interlocks against parse fine, and the one that does not is not a
    // versioning problem the declaration could describe.
    //
    // Expires with the deviation, like the two tests above it: a re-measure
    // that withholds nothing leaves no null to refuse and this fails.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");
    let mut doc: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");

    #[derive(serde::Deserialize)]
    struct V6Doc {
        schema_version: u32,
        runs: Vec<V6Run>,
    }
    #[derive(serde::Deserialize)]
    struct V6Run {
        results: Vec<V6Row>,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct V6Row {
        scaling_efficiency: f64,
    }

    // The gate such a reader checks first does not stop it: the document still
    // declares the version it was built for. Whatever protection it gets, it
    // does not get from the declaration.
    assert_eq!(
        doc["schema_version"], 6,
        "the committed document no longer advertises v6 — the premise of this test, and the \
         runbook's read rule, both need revisiting"
    );

    use serde_json::error::Category;
    let err = serde_json::from_str::<V6Doc>(&raw)
        .err()
        .expect("a reader typed against the v6 `f64` contract must refuse this document outright");
    assert_eq!(
        err.classify(),
        Category::Data,
        "the refusal must be a type error on the changed field, not a syntax or io failure: {err}"
    );
    assert!(
        err.to_string()
            .starts_with("invalid type: null, expected f64"),
        "the refusal must name the nullability as its cause, so the reader's operator can see \
         which contract moved: {err}"
    );

    // The control. Fill in exactly the nulled cells, leave every other byte of
    // the document alone, and the same reader takes all of it.
    let mut filled_in = 0usize;
    let mut published = 0usize;
    for run in doc["runs"].as_array_mut().expect("runs") {
        for row in run["results"].as_array_mut().expect("results") {
            published += 1;
            if row["scaling_efficiency"].is_null() {
                row["scaling_efficiency"] = serde_json::json!(1.0);
                filled_in += 1;
            }
        }
    }
    assert_eq!(
        filled_in, 6,
        "the control only means something against the six nulls the runbook's read rule names"
    );

    let repaired = serde_json::from_str::<V6Doc>(&doc.to_string())
        .expect("with the six nulls filled in, a v6 reader must take the whole document");
    assert_eq!(
        repaired.schema_version, 6,
        "the control must not have moved the declaration it is holding fixed"
    );
    assert_eq!(
        repaired
            .runs
            .iter()
            .map(|run| run.results.len())
            .sum::<usize>(),
        published,
        "the v6 reader must recover every published row, or the refusal above was not caused \
         by the nullability alone"
    );
}

#[test]
fn a_v7_declaration_of_the_committed_document_is_not_refused() {
    // One half of why that refusal had to be bought on the field itself
    // rather than with a `schema_version` bump — the half that binds *here*,
    // in the reader. The committed document is v6 and its `dlq_drain` rows
    // were measured by the pre-barrier driver, and this generator would not
    // object to them under a v7 declaration: `barrierless_flows` only stops a
    // *barrierless* flow from claiming a setup window, and from v7
    // `dlq_drain` merely leaves that set, which permits the barrier shape
    // without requiring it, so `setup_secs: null` with `setup_bound` stays a
    // legal row to read.
    //
    // The producer half — that the same bytes declared v7 are refused per row
    // by the harness's `validate_run`, so the version field is an interlock
    // rather than a label — is pinned by
    // `the_committed_document_is_one_no_v7_producer_could_have_written` in
    // `examples/common/stress_test.rs` (run by `tests/bench_harness.rs`).
    //
    // Pinned because the runbook's reasoning rests on it: if a later rule
    // does make a v7 document require the barrier shape on `dlq_drain`, this
    // test fails and that paragraph has to be rewritten rather than silently
    // becoming true for a different reason.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let raw = std::fs::read_to_string(&path).expect("the committed results document should read");
    assert!(
        raw.contains("\"schema_version\": 6"),
        "the committed document is no longer v6 — this test's premise, and the runbook \
         paragraph it pins, both need revisiting"
    );
    let doc = parse(&raw.replacen("\"schema_version\": 6", "\"schema_version\": 7", 1));
    assert_eq!(doc.schema_version, 7, "the bump did not take");
    chartgen::validate(&doc).expect(
        "a v7 declaration of the committed document is accepted — the misstated lineage is \
         exactly the unchecked cost a version bump would carry here",
    );
}

// ── The committed artifact renders ──────────────────────────────────────────

#[test]
fn the_committed_results_document_renders_every_family() {
    // Guards the pair that ship together: if the committed JSON stops
    // satisfying the contract, this fails here rather than in the CI leg that
    // regenerates the charts.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let doc = chartgen::load(&path).expect("the committed results document should load");

    for chart in Chart::all() {
        for mode in Mode::ALL {
            let svg = chartgen::render_chart_to_string(&doc, chart, mode).unwrap_or_else(|e| {
                panic!("{chart:?} ({mode:?}) should render from the committed doc: {e}")
            });
            assert!(
                svg.starts_with("<svg"),
                "{chart:?} ({mode:?}) did not produce an SVG"
            );
            assert!(
                svg.contains(&doc.generated_at),
                "{chart:?} ({mode:?}) lost the provenance date"
            );
            // The committed SVGs must be exactly what this code renders from
            // the committed document — anyone who updates one half without
            // the other fails here, in `cargo test`, without waiting for a
            // CI leg.
            let committed = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("docs/public/bench")
                .join(chart.filename(mode));
            let committed = std::fs::read_to_string(&committed)
                .unwrap_or_else(|e| panic!("read {}: {e}", committed.display()));
            assert!(
                svg == committed,
                "{chart:?} ({mode:?}): the committed SVG is not what the committed \
                 document renders — regenerate with `cargo run --no-default-features \
                 --example chartgen -- --input benches/results/bench-results.json \
                 --out-dir docs/public/bench`"
            );
        }
    }
}

#[test]
fn payload_variants_keep_the_headline_filenames_and_name_their_payload() {
    // The 64 B charts keep the names the docs embed; the larger payloads are
    // suffixed siblings of the three families that slice on payload. The
    // payload-axis family and the in-process overhead family have no
    // variants: one sweeps payload itself, the other measures a fixed
    // per-message cost.
    let names: Vec<String> = Chart::all()
        .into_iter()
        .map(|c| c.filename(Mode::Light))
        .collect();
    assert_eq!(
        names,
        [
            "throughput-vs-consumers.svg",
            "throughput-vs-payload.svg",
            "parallel-vs-sequenced.svg",
            "dispatch-latency.svg",
            "framework-overhead.svg",
            "throughput-vs-consumers-1kib.svg",
            "parallel-vs-sequenced-1kib.svg",
            "dispatch-latency-1kib.svg",
            "throughput-vs-consumers-64kib.svg",
            "parallel-vs-sequenced-64kib.svg",
            "dispatch-latency-64kib.svg",
        ]
    );
    for family in Family::ALL {
        assert_eq!(
            family.filename(Mode::Dark),
            Chart::headline(family).filename(Mode::Dark),
            "{family:?}: the family's filename must be its headline chart's"
        );
    }

    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benches/results/bench-results.json");
    let doc = chartgen::load(&path).expect("the committed results document should load");
    for chart in Chart::all().into_iter().filter(|c| c.payload != 64) {
        let svg = chartgen::render_chart_to_string(&doc, chart, Mode::Light)
            .unwrap_or_else(|e| panic!("{chart:?} should render: {e}"));
        let label = if chart.payload == 1024 {
            "1 KiB payload"
        } else {
            "64 KiB payload"
        };
        assert!(
            svg.contains(label),
            "{chart:?} does not state its payload in the subtitle"
        );
        assert!(
            !svg.contains("64 B payload"),
            "{chart:?} still carries the headline payload's subtitle"
        );
    }
}

// ── Rule 7: a rate needs a window long enough to be one ─────────────────────

/// An in-process run whose publish rows drained in a few milliseconds — the
/// shape of the committed dataset, where 5,000 messages through an in-process
/// publisher took 0.008 s.
fn inmemory_run_with_short_publish_windows() -> String {
    let mut rows = vec![scenario("consume_parallel", "parallel", 64, 1, 100_000.0)];
    for (flow, mode) in [("publish_single", "parallel"), ("publish_batch", "batch")] {
        rows.push(scenario_with_window(
            flow,
            mode,
            64,
            1,
            631_384.0,
            "no_handler",
            0.0079,
        ));
    }
    format!(
        r#"{{
          "backend": "inmemory",
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "representative": true,
          "results": [{}],
          "failures": [],
          "unsupported": []
        }}"#,
        rows.join(",")
    )
}

#[test]
fn a_publish_row_with_a_sub_second_window_never_becomes_an_overhead_bar() {
    // 631,384 msg/s over 0.008 s is 1,584 ns/msg — a number, but not a rate:
    // the window is shorter than the scheduler's own noise. The harness holds
    // consume rows to a one-second floor before it will call them a
    // framework measurement; the publish rows have no such floor, so the
    // chart has to hold them to it instead of publishing the reciprocal.
    let doc = parse(&document(&inmemory_run_with_short_publish_windows()));
    let svg = chartgen::render_to_string(&doc, Family::FrameworkOverhead, Mode::Light)
        .expect("chart should render");

    for magnitude in ["1584", "1.6k", "1,584"] {
        assert!(
            !svg.contains(magnitude),
            "the overhead chart published {magnitude} ns/msg from a 0.008 s window"
        );
    }
    assert!(
        svg.contains("publish_single") && svg.contains("publish_batch"),
        "the withheld flows must still be named"
    );
    assert!(
        svg.contains("window under 1 s"),
        "the caption must say the window was too short to publish a rate"
    );
    // The withheld flows are not columns: a column with no bar and no n/s
    // marker would read as a zero.
    let columns = texts(&svg)
        .into_iter()
        .filter(|(_, _, _, t)| t == "publish_single" || t == "publish_batch")
        .count();
    assert_eq!(columns, 0, "a withheld flow must not open an axis column");
}

#[test]
fn a_short_window_lower_bound_is_not_drawn() {
    // A setup-bound fifo row from a 0.18 s window: the bound is technically
    // true, but a value read off a window that short is noise, and drawn at
    // 219k msg/s it scaled the whole axis so every real bar became a sliver.
    let mut run = inmemory_run(true);
    run = run.replace(
        &scenario("consume_fifo", "fifo", 64, 1, 4_000.0),
        &scenario_with_window(
            "consume_fifo",
            "fifo",
            64,
            1,
            219_087.0,
            "setup_bound",
            0.18,
        ),
    );
    let doc = parse(&document(&run));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");

    for magnitude in ["219087", "219k", "200k", "250k"] {
        assert!(
            !svg.contains(magnitude),
            "the ordering chart drew or scaled to a lower bound from a 0.18 s window ({magnitude})"
        );
    }
    assert!(
        svg.contains("n/s"),
        "the withheld fifo bar must leave an explicit marker, not a blank slot"
    );
    assert!(
        svg.contains("sequenced (fifo)") && svg.contains("window under 1 s"),
        "the caption must say why the fifo bar is withheld"
    );
    assert!(
        !svg.contains("lower bound (muted bar)"),
        "no lower-bound bar exists, so the lower-bound caption must not appear"
    );
}

#[test]
fn a_framework_row_with_a_sub_second_window_is_refused() {
    // The harness never stamps `framework` on a window under its own floor,
    // so a row like this is a hand-edit or a producer regression — and it is
    // exactly the number the marker system exists to keep off an absolute
    // axis.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario_with_window(
            "consume_parallel",
            "parallel",
            64,
            1,
            57_853.0,
            "framework",
            0.57
        )
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow {
            backend,
            flow,
            what,
        }) => {
            assert_eq!(backend, "kafka");
            assert_eq!(flow, "consume_parallel");
            assert!(what.contains("window"), "wrong reason: {what}");
        }
        other => panic!("expected a MalformedRow refusal, got {other:?}"),
    }
    for family in Family::ALL {
        assert!(
            chartgen::render_to_string(&doc, family, Mode::Light).is_err(),
            "{family:?} rendered a document with a sub-second framework row"
        );
    }
}

#[test]
fn a_row_without_a_measured_window_is_refused() {
    // Every publishability decision now also asks how long the window was; a
    // row that cannot answer cannot be charted, and skipping it would be the
    // silent omission rule 3 forbids.
    for duration in ["0.0", "-1.0", "null"] {
        let row = scenario("consume_parallel", "parallel", 64, 1, 50_000.0).replace(
            "\"duration_secs\": 2.0",
            &format!("\"duration_secs\": {duration}"),
        );
        let run = format!(
            r#"{{
              "backend": "kafka", "representative": true,
              "results": [{row}], "failures": [], "unsupported": []
            }}"#
        );
        let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
        match chartgen::validate(&doc) {
            Err(ChartError::MalformedRow { what, .. }) => {
                assert!(what.contains("duration_secs"), "wrong reason: {what}")
            }
            other => panic!("duration_secs={duration}: expected MalformedRow, got {other:?}"),
        }
    }
}

// ── `supervisor` is a spelling, not a gap ───────────────────────────────────

#[test]
fn the_supervisor_column_is_captioned_as_an_alias_not_a_gap() {
    // The harness assigns the `supervisor` name to SQS and `consume_parallel`
    // to every other backend for the same `run` primitive, and the in-process
    // driver never emits a supervisor row. Captioning that as a gap says a
    // measurement was skipped when nothing was.
    let doc = parse(&document(&inmemory_run(true)));
    let svg = chartgen::render_to_string(&doc, Family::FrameworkOverhead, Mode::Light)
        .expect("chart should render");
    assert!(
        !svg.contains("capability hole): supervisor"),
        "supervisor must not be captioned as an unmeasured gap"
    );
    assert!(
        svg.contains("supervisor") && svg.contains("spelling of consume_parallel"),
        "the caption must explain that supervisor is the SQS spelling of consume_parallel"
    );
}

// ── The caption block may not squash the plot ───────────────────────────────

#[test]
fn identical_explanations_across_modes_collapse_to_one_caption_line() {
    // An SQS run declares the same reason for `consume_parallel` and
    // `consume_fifo`; two three-line captions saying the same thing is what
    // pushed the committed ordering chart's plot body down to ~50px.
    let reason = "not measured in this document: SQS runs only against LocalStack and requires \
                  a LocalStack Pro auth token, which is unavailable in the environment that \
                  produced these results";
    let run = format!(
        r#"{{
          "backend": "sqs", "representative": false,
          "results": [], "failures": [],
          "unsupported": [
            {{ "flow": "publish_single", "reason": "{reason}" }},
            {{ "flow": "publish_batch", "reason": "{reason}" }},
            {{ "flow": "consume_parallel", "reason": "{reason}" }},
            {{ "flow": "consume_fifo", "reason": "{reason}" }},
            {{ "flow": "consume_batch", "reason": "{reason}" }},
            {{ "flow": "consumer_group", "reason": "{reason}" }},
            {{ "flow": "supervisor", "reason": "{reason}" }},
            {{ "flow": "broadcast", "reason": "{reason}" }},
            {{ "flow": "dlq_drain", "reason": "{reason}" }}
          ]
        }}"#
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    assert_eq!(
        svg.matches("LocalStack Pro auth token").count(),
        1,
        "the shared reason must be captioned once, naming both modes"
    );
    assert!(
        svg.contains("sqs / parallel, sequenced (fifo), batch:"),
        "the merged caption must name every mode it covers"
    );
}

#[test]
fn a_caption_a_few_lines_over_budget_grows_the_canvas_instead_of_refusing() {
    // Six backends' worth of qualifiers is a real document, not a pathology:
    // the six-backend results document's ordering chart carried 23 caption
    // lines against a budget of 21 and was refused. A bounded overflow grows
    // the canvas by exactly the lines it needs and keeps the plot body at its
    // minimum; only a runaway caption is still refused (the test below).
    let filler = "x".repeat(120);
    let runs: Vec<String> = (0..2)
        .map(|i| {
            format!(
                r#"{{
                  "backend": "backend{i}", "representative": true,
                  "results": [{}], "failures": [],
                  "unsupported": [
                    {{ "flow": "consume_parallel", "reason": "{filler}-a{i}" }},
                    {{ "flow": "consume_fifo", "reason": "{filler}-b{i}" }},
                    {{ "flow": "consume_batch", "reason": "{filler}-c{i}" }}
                  ]
                }}"#,
                scenario("publish_single", "parallel", 64, 1, 10_000.0)
            )
        })
        .collect();
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        runs.join(",")
    )));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("a caption a few lines over budget grows the canvas rather than refusing");
    let height = canvas_height(&svg);
    assert!(
        height > f64::from(chartgen::HEIGHT),
        "the canvas must grow past {} to seat the caption, got {height}",
        chartgen::HEIGHT
    );
    for (_, y, _, content) in texts(&svg) {
        assert!(
            (0.0..=height).contains(&y),
            "text baseline y={y} is outside the grown canvas of {height}: {content:?}"
        );
    }
    // The plot's actual vertical extent is the y axis itself: plotters draws
    // it as a two-point polyline with one x, and it is the longest such line
    // on the canvas. Tick labels stop short of the boundaries, so a
    // tick-based span would let an undersized plot through.
    let axis_span = vertical_axis_span(&svg).expect("the chart draws a y axis");
    assert!(
        axis_span >= f64::from(chartgen::MIN_PLOT_PX),
        "the plot body spans only {axis_span:.0}px on the grown canvas, under the \
         {}px minimum",
        chartgen::MIN_PLOT_PX
    );
}

/// The vertical span of the longest two-point vertical polyline in `svg`: the
/// y axis, which bounds the plot body exactly.
fn vertical_axis_span(svg: &str) -> Option<f64> {
    svg.split("<polyline")
        .skip(1)
        .filter_map(|chunk| svg_attr(chunk, "points"))
        .filter_map(|points| {
            let pts: Vec<(f64, f64)> = points
                .split_whitespace()
                .filter_map(|p| {
                    let (x, y) = p.split_once(',')?;
                    Some((x.parse().ok()?, y.parse().ok()?))
                })
                .collect();
            match pts.as_slice() {
                [(x1, y1), (x2, y2)] if x1 == x2 => Some((y1 - y2).abs()),
                _ => None,
            }
        })
        .fold(None, |best: Option<f64>, span| {
            Some(best.map_or(span, |b| b.max(span)))
        })
}

#[test]
fn the_plot_body_keeps_a_minimum_height_under_a_tall_caption() {
    // The frame refuses a caption block that leaves the plot under a
    // readable height, rather than rendering bars a few pixels tall. The
    // committed ordering chart carried nineteen caption lines and a ~50px
    // plot; that is a garbage chart, not a chart with a long caption.
    let filler = "x".repeat(120);
    let runs: Vec<String> = (0..4)
        .map(|i| {
            format!(
                r#"{{
                  "backend": "backend{i}", "representative": true,
                  "results": [{}], "failures": [],
                  "unsupported": [
                    {{ "flow": "consume_parallel", "reason": "{filler}-a{i}" }},
                    {{ "flow": "consume_fifo", "reason": "{filler}-b{i}" }},
                    {{ "flow": "consume_batch", "reason": "{filler}-c{i}" }}
                  ]
                }}"#,
                scenario("publish_single", "parallel", 64, 1, 10_000.0)
            )
        })
        .collect();
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        runs.join(",")
    )));
    match chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light) {
        Err(ChartError::Render(msg)) => {
            assert!(msg.contains("leaves no room"), "wrong error: {msg}")
        }
        Ok(svg) => {
            // If it renders, the plot must be tall enough to read: the y-axis
            // tick labels span the plot body.
            let ticks: Vec<f64> = texts(&svg)
                .into_iter()
                .filter(|(x, _, _, t)| *x < Y_TICK_BAND_X && (t.ends_with('k') || t == "0.0"))
                .map(|(_, y, _, _)| y)
                .collect();
            let span = ticks.iter().cloned().fold(0.0, f64::max)
                - ticks.iter().cloned().fold(f64::MAX, f64::min);
            assert!(
                span >= chartgen::MIN_PLOT_PX as f64 * 0.8,
                "the plot body spans only {span:.0}px under a tall caption"
            );
        }
        other => panic!("expected a chart or a Render refusal, got {other:?}"),
    }
}

// ── Review round 1: every absence in a line chart is legible ────────────────

/// A declared, unmeasured backend: every flow in `unsupported[]`, no rows.
fn declared_only_run(backend: &str, reason: &str) -> String {
    let flows = [
        "publish_single",
        "publish_batch",
        "consume_parallel",
        "consume_fifo",
        "consume_batch",
        "consumer_group",
        "supervisor",
        "broadcast",
        "dlq_drain",
    ];
    let declared: Vec<String> = flows
        .iter()
        .map(|f| format!(r#"{{ "flow": "{f}", "reason": "{reason}" }}"#))
        .collect();
    format!(
        r#"{{
          "backend": "{backend}", "representative": false,
          "results": [], "failures": [],
          "unsupported": [{}]
        }}"#,
        declared.join(",")
    )
}

#[test]
fn line_charts_mark_an_unsupported_backend_in_the_legend() {
    // The bar families put an `n/s` marker in the backend's slot; a line
    // chart has no slot, so the legend is where the backend must appear —
    // caption prose alone leaves the plot looking like a four-backend sweep.
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        declared_only_run("sqs", "not measured in this document")
    )));
    for family in [Family::ThroughputVsConsumers, Family::ThroughputVsPayload] {
        let svg =
            chartgen::render_to_string(&doc, family, Mode::Light).expect("chart should render");
        assert!(
            texts(&svg).iter().any(|(_, _, _, t)| t == "sqs (n/s)"),
            "{family:?}: the unsupported backend has no legend marker"
        );
    }
}

#[test]
fn a_missing_category_in_a_measured_series_is_captioned_as_a_gap() {
    // kafka measured 1 and 4 consumers; inmemory establishes 2 as a category.
    // The kafka line correctly does not bridge 1→4, but without a caption the
    // missing point reads as a smaller sweep — or as a cell that failed.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{},{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 20_000.0),
        scenario("consume_parallel", "parallel", 64, 4, 60_000.0)
    );
    // A second backend establishes the 2-consumer category.
    let full = format!(
        r#"{{
          "backend": "nats", "representative": true,
          "results": [{},{},{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 5_000.0),
        scenario("consume_parallel", "parallel", 64, 2, 9_000.0),
        scenario("consume_parallel", "parallel", 64, 4, 16_000.0)
    );
    let doc = parse(&document(&format!(
        "{},{},{}",
        inmemory_run(true),
        run,
        full
    )));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    // The caption wraps, so assert on the joined text runs.
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        caption.contains("kafka: partial"),
        "a series with a missing category must be captioned partial"
    );
    assert!(
        caption.contains("a gap, not a capability hole") && caption.contains("consumers 2"),
        "the missing category must be named as a gap: {caption}"
    );
}

#[test]
fn a_short_window_setup_bound_cell_is_captioned_as_too_short_in_the_line_charts() {
    // On a barrier-holding flow, `setup_bound` with a recorded setup window
    // means exactly one thing: the drain was under the floor. Captioning it
    // as "window includes coordination cost" names the wrong cause.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{},{},{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 68_000.0),
        scenario_with_window(
            "consume_parallel",
            "parallel",
            1024,
            1,
            57_853.0,
            "setup_bound",
            0.57
        ),
        scenario_with_window(
            "consume_parallel",
            "parallel",
            65536,
            1,
            2_521.0,
            "setup_bound",
            1.98
        )
        .replace("\"setup_secs\": 0.4", "\"setup_secs\": null")
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsPayload, Mode::Light)
        .expect("chart should render");
    assert!(
        svg.contains("kafka: partial"),
        "the kafka series must be partial"
    );
    assert!(
        svg.contains("window under 1 s") && svg.contains("1 KiB"),
        "the sub-second cell must be captioned as too short, by category: {svg}"
    );
    assert!(
        svg.contains("coordination cost") && svg.contains("64 KiB"),
        "the long-window setup-bound cell keeps the coordination-cost caption"
    );
    assert!(!svg.contains("57853") && !svg.contains("57.9k"));
}

#[test]
fn the_latency_panel_accounts_for_every_backend() {
    // The refusal panel withholds every percentile for one shared reason,
    // but a chart that names no backend cannot show that sqs was never
    // measured while the other five were.
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        declared_only_run("sqs", "not measured in this document")
    )));
    let svg = chartgen::render_to_string(&doc, Family::DispatchLatency, Mode::Light)
        .expect("panel should render");
    assert!(
        svg.contains("inmemory") && svg.contains("corpus-mode"),
        "the panel must name the backends whose corpus-mode percentiles are withheld"
    );
    assert!(
        svg.contains("sqs") && svg.contains("no measured rows"),
        "the panel must distinguish a backend with no rows at all"
    );
}

#[test]
fn empty_provenance_fields_are_refused() {
    // The provenance block is the artifact's reason to exist; a v4 document
    // that omits the toolchain or the host cannot render a complete one.
    let base = document(&inmemory_run(true));
    for (needle, replacement, what) in [
        (
            r#""rust_version": "rustc 1.91.1""#,
            r#""rust_version": """#,
            "rust_version",
        ),
        (r#""cpu": "aarch64""#, r#""cpu": " ""#, "hardware.cpu"),
        (
            r#""os": "Debian GNU/Linux 13""#,
            r#""os": """#,
            "hardware.os",
        ),
    ] {
        assert!(base.contains(needle), "fixture drifted: {needle}");
        let doc = parse(&base.replace(needle, replacement));
        match chartgen::validate(&doc) {
            Err(ChartError::MissingProvenance { what: got }) => assert_eq!(got, what),
            other => panic!("{what}: expected MissingProvenance, got {other:?}"),
        }
    }
}

#[test]
fn a_failure_without_an_error_is_refused() {
    // failures[] is the loud account of what happened; an entry with no
    // diagnostic is a coordinate, not an account — and it must not exempt an
    // empty run from the silent-run rule.
    let run = r#"{
          "backend": "kafka", "representative": true,
          "results": [],
          "failures": [{ "flow": "consume_parallel", "payload_bytes": 64, "consumers": 1,
                         "handler": "zero (no-op)", "method": "drain", "error": " " }],
          "unsupported": []
        }"#;
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("error"), "wrong reason: {what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

// ── Review round 2 ──────────────────────────────────────────────────────────

#[test]
fn a_marker_that_contradicts_its_flow_is_refused() {
    // `no_handler` says "no consumer was constructed" — only a publish flow
    // can say that. A consume row wearing it would be published as an
    // absolute cost without the window rule ever seeing it.
    for (flow, mode, cost) in [
        ("consume_parallel", "parallel", "no_handler"),
        ("publish_single", "parallel", "framework"),
        ("publish_batch", "batch", "setup_bound"),
        ("publish_single", "parallel", "handler_bound"),
    ] {
        let run = format!(
            r#"{{
              "backend": "kafka", "representative": true,
              "results": [{}], "failures": [], "unsupported": []
            }}"#,
            scenario_with_cost(flow, mode, 64, 1, 50_000.0, cost)
        );
        let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
        match chartgen::validate(&doc) {
            Err(ChartError::MalformedRow { what, .. }) => {
                assert!(what.contains(cost), "{flow}/{cost}: wrong reason: {what}")
            }
            other => panic!("{flow}/{cost}: expected MalformedRow, got {other:?}"),
        }
    }
}

#[test]
fn a_category_no_backend_can_publish_still_reaches_the_axis_and_caption() {
    // Every backend's 64 KiB cell is setup-bound. The category must still be
    // on the axis and every backend's caption must name it; dropping the
    // column reads as a two-payload sweep.
    let rows = format!(
        "{},{},{}",
        scenario("consume_parallel", "parallel", 64, 1, 60_000.0),
        scenario("consume_parallel", "parallel", 1024, 1, 40_000.0),
        scenario_with_window(
            "consume_parallel",
            "parallel",
            65536,
            1,
            3_000.0,
            "setup_bound",
            0.5
        )
    );
    let a = format!(
        r#"{{ "backend": "kafka", "representative": true, "results": [{rows}], "failures": [], "unsupported": [] }}"#
    );
    let b = format!(
        r#"{{ "backend": "nats", "representative": true, "results": [{rows}], "failures": [], "unsupported": [] }}"#
    );
    let doc = parse(&document(&format!("{a},{b}")));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsPayload, Mode::Light)
        .expect("chart should render");
    let labels: Vec<String> = texts(&svg).into_iter().map(|(_, _, _, t)| t).collect();
    assert!(
        labels.iter().any(|t| t == "64 KiB"),
        "the unpublishable category left the axis"
    );
    let caption = labels.join(" ");
    assert!(
        caption.contains("kafka: partial") && caption.contains("nats: partial"),
        "every backend must account for the withheld category: {caption}"
    );
}

#[test]
fn a_partial_shape_only_series_keeps_its_withheld_accounting() {
    // A non-representative series that measured two of three categories:
    // the shape-only caveat must not swallow the reason the third is absent.
    let run = format!(
        r#"{{
          "backend": "sqs", "representative": false,
          "broker": {{ "name": "LocalStack", "version": "x", "deployment": "localstack" }},
          "results": [{},{},{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 900.0),
        scenario("consume_parallel", "parallel", 1024, 1, 800.0),
        scenario_with_window(
            "consume_parallel",
            "parallel",
            65536,
            1,
            700.0,
            "setup_bound",
            0.4
        )
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsPayload, Mode::Light)
        .expect("chart should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(caption.contains("sqs: shape only"), "{caption}");
    assert!(
        caption.contains("window under 1 s") && caption.contains("64 KiB"),
        "the shape-only series lost its withheld cell: {caption}"
    );
}

#[test]
fn a_sleeping_handler_cell_is_captioned_as_measured_not_as_a_gap() {
    // A handler_bound row is a real measurement that the charts refuse on
    // purpose; "no measurement" is the wrong word for it in both bar families.
    let mut rows = vec![scenario_with_cost(
        "consume_parallel",
        "parallel",
        64,
        1,
        470.0,
        "handler_bound",
    )];
    rows.push(scenario("publish_single", "parallel", 64, 1, 50_000.0));
    let run = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        rows.join(",")
    );
    let doc = parse(&document(&run));
    for family in [Family::ParallelVsSequenced, Family::FrameworkOverhead] {
        let svg =
            chartgen::render_to_string(&doc, family, Mode::Light).expect("chart should render");
        let caption = texts(&svg)
            .into_iter()
            .map(|(_, _, _, t)| t)
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            caption.contains("simulated sleep"),
            "{family:?}: the sleeping-handler cell must be captioned as measured but withheld: {caption}"
        );
        assert!(
            !caption.contains("a gap, not a capability hole): consume_parallel")
                && !caption.contains("inmemory / parallel: no measurement"),
            "{family:?}: a measured cell was captioned as a gap: {caption}"
        );
    }
}

#[test]
fn an_axis_peak_that_cannot_take_headroom_is_refused() {
    // Headroom is a multiplication; near f64::MAX it overflows to infinity
    // and plotters maps every coordinate to NaN in a clean-looking file.
    // Since v6 a consume row's rate is re-derived from integer counts, so no
    // valid method-measured row can carry such a rate; the FIFO lower-bound
    // bar has no account and still scales the bar chart's axis.
    let huge = format!("{:e}", f64::MAX / 1.05);
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_fifo", "fifo", 64, 1, 1.0).replace(
            "\"throughput_msg_per_sec\": 1,",
            &format!("\"throughput_msg_per_sec\": {huge},")
        )
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light) {
        Err(ChartError::Render(msg)) => assert!(msg.contains("headroom"), "{msg}"),
        other => panic!("expected a Render refusal, got {other:?}"),
    }
}

// ── Review round 3 ──────────────────────────────────────────────────────────

#[test]
fn a_sleeping_handler_row_stamped_as_shove_cost_is_refused() {
    // The marker is derived from the handler profile; a heavy handler whose
    // row claims `framework` would be published as shove's own cost.
    for (handler, cost) in [
        ("heavy (1-5s)", "framework"),
        ("slow (50-300ms)", "setup_bound"),
        ("zero (no-op)", "handler_bound"),
        ("fast (1-5ms)", "handler_amortised"),
    ] {
        let row = scenario_with_cost("consume_parallel", "parallel", 64, 1, 470.0, cost)
            .replace(
                "\"handler\": \"zero (no-op)\"",
                &format!("\"handler\": \"{handler}\""),
            )
            .replace(
                "\"handler\": \"slow (50-300ms)\"",
                &format!("\"handler\": \"{handler}\""),
            );
        let run = format!(
            r#"{{
              "backend": "kafka", "representative": true,
              "results": [{row}], "failures": [], "unsupported": []
            }}"#
        );
        let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
        match chartgen::validate(&doc) {
            Err(ChartError::MalformedRow { what, .. }) => {
                assert!(
                    what.contains(cost),
                    "{handler}/{cost}: wrong reason: {what}"
                )
            }
            other => panic!("{handler}/{cost}: expected MalformedRow, got {other:?}"),
        }
    }
}

#[test]
fn a_flow_with_the_wrong_mode_is_refused() {
    // Family 3 places bars by `mode`; a `consume_batch` row saying
    // `parallel` would publish a batch number as the parallel bar.
    for (flow, mode, cost) in [
        ("consume_batch", "parallel", "framework"),
        ("consume_fifo", "parallel", "setup_bound"),
        ("consume_parallel", "batch", "framework"),
        ("publish_batch", "parallel", "no_handler"),
    ] {
        let run = format!(
            r#"{{
              "backend": "kafka", "representative": true,
              "results": [{}], "failures": [], "unsupported": []
            }}"#,
            scenario_with_cost(flow, mode, 64, 1, 50_000.0, cost)
        );
        let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
        match chartgen::validate(&doc) {
            Err(ChartError::MalformedRow { what, .. }) => {
                assert!(what.contains("mode"), "{flow}/{mode}: wrong reason: {what}")
            }
            other => panic!("{flow}/{mode}: expected MalformedRow, got {other:?}"),
        }
    }
}

#[test]
fn a_failed_bar_cell_is_captioned_as_failed_not_as_a_gap() {
    // A cell in failures[] is an absence with a recorded cause; the bar
    // families must not also call it a gap.
    let failure = |flow: &str| {
        let method = if flow == "consume_parallel" {
            r#""method": "drain","#
        } else {
            ""
        };
        format!(
            r#"{{ "flow": "{flow}", "payload_bytes": 64, "consumers": 1, "tier": "moderate",
                 "handler": "zero (no-op)", {method} "error": "timeout after 60s" }}"#
        )
    };
    let kafka = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [{},{}], "unsupported": []
        }}"#,
        scenario("publish_single", "parallel", 64, 1, 50_000.0),
        failure("consume_parallel"),
        failure("consume_fifo")
    );
    let inmemory = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "results": [{}], "failures": [{}], "unsupported": []
        }}"#,
        scenario("consumer_group", "parallel", 64, 1, 50_000.0),
        failure("consume_parallel")
    );
    let doc = parse(&document(&format!("{inmemory},{kafka}")));
    for family in [Family::ParallelVsSequenced, Family::FrameworkOverhead] {
        let svg =
            chartgen::render_to_string(&doc, family, Mode::Light).expect("chart should render");
        let caption = texts(&svg)
            .into_iter()
            .map(|(_, _, _, t)| t)
            .collect::<Vec<_>>()
            .join(" ");
        assert!(caption.contains("failed"), "{family:?}: {caption}");
        assert!(
            !caption.contains("kafka / parallel: no measurement")
                && !caption.contains("kafka / parallel, sequenced (fifo): no measurement")
                && !caption.contains("capability hole): consume_parallel"),
            "{family:?}: a failed cell was captioned as a gap: {caption}"
        );
    }
}

#[test]
fn a_sleeping_handler_only_line_slice_is_not_labelled_setup_bound() {
    let row = scenario_with_cost(
        "consume_parallel",
        "parallel",
        64,
        1,
        470.0,
        "handler_bound",
    )
    .replace(
        "\"handler\": \"zero (no-op)\"",
        "\"handler\": \"slow (50-300ms)\"",
    );
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{row}], "failures": [], "unsupported": []
        }}"#
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        !caption.contains("kafka: setup-bound"),
        "a sleeping-handler slice was labelled setup-bound: {caption}"
    );
    assert!(caption.contains("simulated sleep"), "{caption}");
}

// ── Review round 4 ──────────────────────────────────────────────────────────

#[test]
fn a_barrier_less_flow_cannot_carry_the_framework_marker() {
    // Through v6 `consume_fifo` and `dlq_drain` held no readiness barrier, so
    // the harness could never certify their window as a drain; a `framework`
    // row for either would reach the ordering chart as an absolute bar. The
    // fixture is a v6 document, so that is the rule under test here —
    // `a_framework_dlq_row_is_refused_in_v6_and_published_in_v7` covers the
    // one flow that crossed the boundary, and
    // `consume_fifo_stays_barrierless_on_both_sides_of_the_version_boundary`
    // the one that did not.
    for (flow, mode) in [("consume_fifo", "fifo"), ("dlq_drain", "parallel")] {
        let run = format!(
            r#"{{
              "backend": "kafka", "representative": true,
              "results": [{}], "failures": [], "unsupported": []
            }}"#,
            scenario_with_cost(flow, mode, 64, 1, 50_000.0, "framework")
        );
        let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
        match chartgen::validate(&doc) {
            Err(ChartError::MalformedRow { what, .. }) => {
                assert!(what.contains("barrier"), "{flow}: wrong reason: {what}")
            }
            other => panic!("{flow}: expected MalformedRow, got {other:?}"),
        }
    }
}

#[test]
fn the_overhead_chart_discloses_short_windows_behind_setup_bound_flows() {
    // The committed in-process fifo row is setup-bound *and* 0.18 s long;
    // "coordination cost" alone hides the second reason it cannot be a rate.
    let mut run = inmemory_run(true);
    run = run.replace(
        &scenario("consume_fifo", "fifo", 64, 1, 4_000.0),
        &scenario_with_window(
            "consume_fifo",
            "fifo",
            64,
            1,
            219_087.0,
            "setup_bound",
            0.18,
        ),
    );
    let doc = parse(&document(&run));
    let svg = chartgen::render_to_string(&doc, Family::FrameworkOverhead, Mode::Light)
        .expect("chart should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        caption.contains("consume_fifo (0.180 s)"),
        "the short fifo window must be disclosed with its length: {caption}"
    );
    assert!(
        !caption.contains("no framework number published): consume_fifo"),
        "a sub-second fifo row must not be filed under coordination cost alone: {caption}"
    );
}

#[test]
fn an_sqs_supervisor_row_is_charted_as_the_parallel_consume_it_spells() {
    // `supervisor` is the SQS name for the parallel-consume primitive; a
    // measured SQS run must appear in the consume slices (shape-only, since
    // LocalStack is not representative), not be captioned as a gap.
    let run = format!(
        r#"{{
          "backend": "sqs", "representative": false,
          "broker": {{ "name": "LocalStack", "version": "x", "deployment": "localstack" }},
          "results": [{},{}], "failures": [],
          "unsupported": [
            {{ "flow": "consume_parallel", "reason": "spelled supervisor on this backend" }},
            {{ "flow": "consume_fifo", "reason": "no fifo on sqs in this harness" }},
            {{ "flow": "consume_batch", "reason": "no batch on sqs" }}
          ]
        }}"#,
        scenario("supervisor", "parallel", 64, 1, 900.0),
        scenario("supervisor", "parallel", 64, 2, 1_700.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    for family in [Family::ThroughputVsConsumers, Family::ParallelVsSequenced] {
        let svg =
            chartgen::render_to_string(&doc, family, Mode::Light).expect("chart should render");
        let caption = texts(&svg)
            .into_iter()
            .map(|(_, _, _, t)| t)
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            caption.contains("sqs") && caption.contains("shape only"),
            "{family:?}: the sqs supervisor rows must be charted shape-only: {caption}"
        );
        assert!(
            caption.contains("measured as supervisor"),
            "{family:?}: the alias must be captioned: {caption}"
        );
        assert!(
            !caption.contains("sqs / parallel: spelled supervisor")
                && !caption.contains("sqs: spelled supervisor"),
            "{family:?}: a measured alias was captioned as absent: {caption}"
        );
        // The document's own declaration for the canonical flow is the
        // explanation of the alias; it is carried verbatim, not dropped.
        assert!(
            caption.contains("measured as supervisor — spelled supervisor on this backend"),
            "{family:?}: the declared reason for the alias was dropped: {caption}"
        );
    }
}

#[test]
fn a_payload_size_outside_the_harness_set_is_refused() {
    // The formatter truncates: 1536 B would be labelled "1 KiB" beside the
    // real 1 KiB category. The harness only ever writes 64, 1024 and 65536.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 1536, 1, 50_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("payload"), "wrong reason: {what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
    let failed = r#"{
          "backend": "nats", "representative": true,
          "results": [],
          "failures": [{ "flow": "consume_parallel", "payload_bytes": 4096, "consumers": 1,
                         "method": "drain", "error": "x" }],
          "unsupported": []
        }"#;
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), failed)));
    assert!(
        matches!(
            chartgen::validate(&doc),
            Err(ChartError::MalformedRow { .. })
        ),
        "a failure coordinate outside the payload set must be refused too"
    );
}

#[test]
fn an_absurdly_long_backend_name_does_not_panic_the_layout() {
    // Legend and caption geometry are computed from document strings; a
    // pathological name must end in a refusal or a rendered chart, never a
    // panic from overflowing arithmetic.
    let name = "b".repeat(300_000);
    let run = format!(
        r#"{{
          "backend": "{name}", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 50_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    for family in Family::ALL {
        // Either outcome is acceptable; a panic is not.
        let _ = chartgen::render_to_string(&doc, family, Mode::Light);
    }
}

// ── Review round 5 ──────────────────────────────────────────────────────────

#[test]
fn an_unknown_handler_label_is_refused() {
    // The marker is derived from a closed set of handler profiles; a label
    // the harness never writes cannot certify any marker, least of all
    // `framework`.
    let row = scenario("consume_parallel", "parallel", 64, 1, 50_000.0).replace(
        "\"handler\": \"zero (no-op)\"",
        "\"handler\": \"glacial (10s)\"",
    );
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{row}], "failures": [], "unsupported": []
        }}"#
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("glacial"), "wrong reason: {what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn a_shape_only_lower_bound_bar_still_says_lower_bound() {
    // A non-representative fifo bar contributes shape from a setup-bound
    // window; "shape only" does not tell the reader the shape's fifo bar is
    // itself only a lower bound.
    let run = format!(
        r#"{{
          "backend": "sqs", "representative": false,
          "broker": {{ "name": "LocalStack", "version": "x", "deployment": "localstack" }},
          "results": [{},{}], "failures": [],
          "unsupported": [{{ "flow": "consume_batch", "reason": "no batch on sqs" }}]
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 900.0),
        scenario("consume_fifo", "fifo", 64, 1, 400.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        caption.contains("sqs / sequenced (fifo): lower bound")
            || caption.contains("sqs / sequenced (fifo): lower bound (muted bar)"),
        "the shape-only fifo bar lost its lower-bound disclosure: {caption}"
    );
}

// ── Review round 6 ──────────────────────────────────────────────────────────

#[test]
fn a_failure_only_line_slice_is_captioned_as_failed_not_as_a_gap() {
    // kafka's only presence in the slice is a recorded failure; the caption
    // must say failed, and must not also call the backend a gap.
    let run = r#"{
          "backend": "kafka", "representative": true,
          "results": [],
          "failures": [{ "flow": "consume_parallel", "payload_bytes": 64, "consumers": 1,
                         "handler": "zero (no-op)", "method": "drain",
                         "error": "timeout after 60s" }],
          "unsupported": []
        }"#;
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(caption.contains("kafka: failed to run"), "{caption}");
    assert!(
        !caption.contains("kafka: no measurement"),
        "a failed cell was captioned as a gap: {caption}"
    );
    assert!(
        texts(&svg).iter().any(|(_, _, _, t)| t == "kafka (failed)"),
        "the legend must mark the failed backend"
    );
}

#[test]
fn disjoint_worker_counts_are_not_captioned_as_shared() {
    // parallel measured only at 1 worker, fifo only at 8: there is no shared
    // count, and the caption must say so instead of claiming one.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{},{}], "failures": [],
          "unsupported": [{{ "flow": "consume_batch", "reason": "n/a" }}]
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 60_000.0),
        scenario("consume_fifo", "fifo", 64, 8, 20_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        caption
            .contains("kafka / sequenced (fifo): measured at 8 workers (no worker count is shared"),
        "{caption}"
    );
    assert!(
        !caption.contains("kafka / sequenced (fifo): measured at 8 workers (the least-parallel count the measured modes share)"),
        "a disjoint count was captioned as shared: {caption}"
    );
}

// ── Review round 7 ──────────────────────────────────────────────────────────

#[test]
fn a_handler_profile_whose_cells_all_failed_still_reaches_the_provenance() {
    // The provenance line states which handler profiles the dataset was
    // measured under; a profile whose every cell failed was still run.
    let run = r#"{
          "backend": "kafka", "representative": true,
          "results": [],
          "failures": [{ "flow": "consume_parallel", "payload_bytes": 64, "consumers": 1,
                         "handler": "heavy (1-5s)", "method": "drain",
                         "error": "timeout after 600s" }],
          "unsupported": []
        }"#;
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    for (family, svg) in render_all(&doc) {
        let caption = texts(&svg)
            .into_iter()
            .map(|(_, _, _, t)| t)
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            caption.contains("heavy (1-5s)"),
            "{family:?}: the failed cells' handler profile is missing from the provenance: {caption}"
        );
    }
}

#[test]
fn an_unsupported_entry_for_a_flow_unknown_to_the_chart_is_named() {
    // Unknown flows are tolerated as additive, but a declared entry for one
    // must not vanish just because no column exists for it.
    let run = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "results": [{}],
          "failures": [],
          "unsupported": [{{ "flow": "consume_streaming", "reason": "no streaming primitive yet" }}]
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 50_000.0)
    );
    let doc = parse(&document(&run));
    let svg = chartgen::render_to_string(&doc, Family::FrameworkOverhead, Mode::Light)
        .expect("chart should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        caption.contains("consume_streaming") && caption.contains("no streaming primitive yet"),
        "the unknown-flow declaration vanished: {caption}"
    );
}

// ── Review round 8 ──────────────────────────────────────────────────────────

#[test]
fn contradictory_or_duplicate_declarations_are_refused() {
    let failure = r#"{ "flow": "consume_parallel", "payload_bytes": 64, "consumers": 1,
                       "handler": "zero (no-op)", "method": "drain", "error": "timeout" }"#;
    let cases = [
        (
            "failed and declared unsupported",
            format!(
                r#"{{ "backend": "kafka", "representative": true, "results": [],
                     "failures": [{failure}],
                     "unsupported": [{{ "flow": "consume_parallel", "reason": "not here" }}] }}"#
            ),
        ),
        (
            "duplicate unsupported declarations",
            format!(
                r#"{{ "backend": "kafka", "representative": true, "results": [{}],
                     "failures": [],
                     "unsupported": [{{ "flow": "consume_batch", "reason": "a" }},
                                     {{ "flow": "consume_batch", "reason": "b" }}] }}"#,
                scenario("publish_single", "parallel", 64, 1, 10.0)
            ),
        ),
        (
            "failure without a handler",
            r#"{ "backend": "kafka", "representative": true, "results": [],
                 "failures": [{ "flow": "consume_parallel", "payload_bytes": 64, "consumers": 1,
                                "method": "drain", "error": "timeout" }],
                 "unsupported": [] }"#
                .to_string(),
        ),
    ];
    for (what, run) in cases {
        let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
        assert!(
            matches!(
                chartgen::validate(&doc),
                Err(ChartError::MalformedRow { .. })
            ),
            "{what}: expected MalformedRow, got {:?}",
            chartgen::validate(&doc)
        );
        for family in Family::ALL {
            assert!(
                chartgen::render_to_string(&doc, family, Mode::Light).is_err(),
                "{what}: {family:?} rendered a refused document"
            );
        }
    }
}

// ── Review round 9 ──────────────────────────────────────────────────────────

#[test]
fn a_setup_bound_row_the_harness_would_have_called_framework_is_refused() {
    // A negligible handler on a barrier flow with a recorded setup window
    // and a window over the floor is exactly what the harness stamps
    // `framework`; `setup_bound` on such a row is a hand-edit. Likewise a
    // barrier-less flow never records a setup window at all.
    let over_floor = scenario_with_window(
        "consume_parallel",
        "parallel",
        64,
        1,
        50_000.0,
        "setup_bound",
        2.0,
    );
    let fifo_with_setup = scenario("consume_fifo", "fifo", 64, 1, 4_000.0)
        .replace("\"setup_secs\": null", "\"setup_secs\": 0.4");
    for (what, row) in [
        ("setup_bound over the floor", over_floor),
        ("fifo with setup_secs", fifo_with_setup),
    ] {
        let run = format!(
            r#"{{
              "backend": "kafka", "representative": true,
              "results": [{row}], "failures": [], "unsupported": []
            }}"#
        );
        let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
        assert!(
            matches!(
                chartgen::validate(&doc),
                Err(ChartError::MalformedRow { .. })
            ),
            "{what}: expected MalformedRow, got {:?}",
            chartgen::validate(&doc)
        );
    }
}

#[test]
fn a_legend_entry_that_cannot_fit_the_canvas_is_refused() {
    let name = "b".repeat(200);
    let run = format!(
        r#"{{
          "backend": "{name}", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 50_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    match chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light) {
        Err(ChartError::Render(msg)) => assert!(msg.contains("legend"), "{msg}"),
        other => panic!("expected a Render refusal, got {other:?}"),
    }
}

// ── Review round 10 ─────────────────────────────────────────────────────────

#[test]
fn every_published_bar_carries_a_value_label() {
    // On a shared linear axis one fast backend makes the others a few
    // pixels tall; the label is what keeps them readable. Lower bounds are
    // labelled with the ≥ they are.
    let doc = parse(&document(&inmemory_run(true)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    let labels: Vec<String> = texts(&svg).into_iter().map(|(_, _, _, t)| t).collect();
    assert!(
        labels.iter().any(|t| t == "10k"),
        "parallel bar has no value label: {labels:?}"
    );
    assert!(
        labels.iter().any(|t| t == "≥4.0k"),
        "the lower-bound bar must be labelled with ≥: {labels:?}"
    );
    let svg = chartgen::render_to_string(&doc, Family::FrameworkOverhead, Mode::Light)
        .expect("chart should render");
    let labels: Vec<String> = texts(&svg).into_iter().map(|(_, _, _, t)| t).collect();
    // 1e9 / 10_000 msg/s = 100,000 ns
    assert!(
        labels.iter().any(|t| t == "100k"),
        "overhead bar has no value label: {labels:?}"
    );
}

#[test]
fn a_shape_only_bar_carries_no_value_and_no_absolute_bound() {
    let run = format!(
        r#"{{
          "backend": "sqs", "representative": false,
          "broker": {{ "name": "LocalStack", "version": "x", "deployment": "localstack" }},
          "results": [{},{}], "failures": [],
          "unsupported": [{{ "flow": "consume_batch", "reason": "no batch on sqs" }}]
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 777.0),
        scenario("consume_fifo", "fifo", 64, 1, 333.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    let labels: Vec<String> = texts(&svg).into_iter().map(|(_, _, _, t)| t).collect();
    assert!(
        !labels.iter().any(|t| t == "777" || t == "≥333"),
        "a shape-only bar was labelled with its magnitude: {labels:?}"
    );
    let caption = labels.join(" ");
    assert!(
        caption.contains("sqs / sequenced (fifo): lower bound from a window")
            && caption.contains("its height is not the bound"),
        "{caption}"
    );
    assert!(
        !caption.contains("sqs / sequenced (fifo): lower bound (muted bar)"),
        "a shape-only bar was captioned with an absolute bound: {caption}"
    );
}

// ── Review round 11 ─────────────────────────────────────────────────────────

#[test]
fn a_document_that_ran_no_cell_states_so_in_the_provenance() {
    let doc = parse(&document(&declared_only_run(
        "sqs",
        "not measured in this document",
    )));
    // Only the latency panel renders without an in-process run or any data.
    let svg = chartgen::render_to_string(&doc, Family::DispatchLatency, Mode::Light)
        .expect("panel should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        caption.contains("handler: none — no cells were run"),
        "an empty document must state its missing handler profile: {caption}"
    );
}

// ── Review round 13 ─────────────────────────────────────────────────────────

#[test]
fn a_slice_with_no_publishable_point_renders_its_account_instead_of_refusing() {
    // A faster host can leave every 64 B cell under the window floor. That
    // is a chart full of explanations, not a reason to refuse every family.
    let rows: Vec<String> = [1u32, 2, 4]
        .iter()
        .map(|c| {
            scenario_with_window(
                "consume_parallel",
                "parallel",
                64,
                *c,
                500_000.0,
                "setup_bound",
                0.3,
            )
        })
        .collect();
    let run = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "results": [{},{}], "failures": [], "unsupported": []
        }}"#,
        rows.join(","),
        scenario("consume_parallel", "parallel", 1024, 1, 40_000.0)
    );
    let doc = parse(&document(&run));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("a wholly withheld slice must still render its account");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        caption.contains("inmemory: measured, but no drain rate")
            && caption.contains("window under 1 s")
            && caption.contains("consumers 1, 2, 4"),
        "{caption}"
    );
    assert!(!svg.contains("500000") && !svg.contains("500k"));
}

// ── The redesign's own guards: slots, end labels, log decades ───────────────

/// A run for an arbitrary backend name with one plottable framework row, so
/// slot-assignment tests can put unknown backends on a line chart.
fn plottable_run(backend: &str) -> String {
    format!(
        r#"{{
          "backend": "{backend}", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario_with_cost("consume_parallel", "parallel", 64, 1, 12_000.0, "framework")
    )
}

#[test]
fn one_unknown_backend_takes_the_overflow_slot_and_a_second_is_refused() {
    // The palette has seven fixed backend slots and one validated spare. One
    // unknown backend renders beside every fixed one (on the spare hue —
    // never a generated one); a second has no validated hue left and must be
    // a loud error, not an invented colour.
    let fixed = [
        "inmemory",
        "kafka",
        "nats",
        "nats-core",
        "rabbitmq",
        "redis",
        "sqs",
    ];
    let mut runs: Vec<String> = fixed.iter().map(|b| plottable_run(b)).collect();
    runs.push(plottable_run("zeromq"));
    let one = parse(&document(&runs.join(",")));
    let svg = chartgen::render_to_string(&one, Family::ThroughputVsConsumers, Mode::Light)
        .expect("one unknown backend fits the overflow slot");
    assert!(svg.contains("zeromq") && svg.contains("nats-core"));

    let two = parse(&document(&format!(
        "{},{}",
        plottable_run("zeromq"),
        plottable_run("pulsar")
    )));
    match chartgen::render_to_string(&two, Family::ThroughputVsConsumers, Mode::Light) {
        Err(ChartError::Render(msg)) => assert!(
            msg.contains("palette slot"),
            "the refusal must name the missing slot: {msg}"
        ),
        other => panic!("a second unknown backend must refuse to render: {other:?}"),
    }
}

#[test]
fn every_plotted_line_carries_a_direct_end_label() {
    // The end labels are the identity relief for the sub-3:1 light-mode
    // series (and the CVD channel): each plotted backend's name appears once
    // in the legend and once at its line's end. The run needs several points
    // in the headline slice so the legend entry is the bare backend name — a
    // single-point run is labelled "inmemory (single point)" and would count
    // the end label alone.
    let rows: Vec<String> = [1u32, 2, 4]
        .iter()
        .map(|c| {
            scenario(
                "consume_parallel",
                "parallel",
                64,
                *c,
                10_000.0 * f64::from(*c),
            )
        })
        .collect();
    let run = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        rows.join(",")
    );
    let doc = parse(&document(&run));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    let names: Vec<String> = texts(&svg)
        .into_iter()
        .map(|(_, _, _, c)| c)
        .filter(|c| c == "inmemory")
        .collect();
    assert_eq!(
        names.len(),
        2,
        "expected the legend entry plus exactly one end label"
    );
}

#[test]
fn an_absolute_line_axis_is_log_scaled_with_decade_ticks() {
    // A linear axis lets one fast backend crush every other line into the
    // baseline; the absolute line families publish on a log axis instead,
    // and the axis says so on its face.
    let doc = parse(&document(&inmemory_run(true)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    assert!(
        svg.contains("log scale"),
        "the y-axis description must name the log scale"
    );
    // The fixture's family-1 rows sit in the tens of thousands; a linear
    // axis would label 20k/30k-style ticks, a decade axis labels the decade.
    let ticks: Vec<String> = texts(&svg)
        .into_iter()
        .filter(|(x, _, _, c)| *x < Y_TICK_BAND_X && !c.is_empty())
        .map(|(_, _, _, c)| c)
        .collect();
    assert!(
        ticks.iter().any(|t| t == "10k" || t == "10.0k"),
        "expected a decade tick on the log axis, got {ticks:?}"
    );
}

// ── Redesign diff-review round-1 guards ─────────────────────────────────────

#[test]
fn a_long_backend_name_widens_the_end_label_gutter() {
    // The overflow palette slots admit unknown backends with names far wider
    // than the fixed six. The gutter must grow to fit what it labels — a
    // clipped end label mis-names the series it exists to identify.
    let rows: Vec<String> = [1u32, 2, 4]
        .iter()
        .map(|c| {
            scenario(
                "consume_parallel",
                "parallel",
                64,
                *c,
                9_000.0 * f64::from(*c),
            )
        })
        .collect();
    let run = format!(
        r#"{{
          "backend": "charlie-backend-name", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        rows.join(",")
    );
    let doc = parse(&document(&run));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("a 20-char backend name must render");
    let names: Vec<(f64, f64, f64, String)> = texts(&svg)
        .into_iter()
        .filter(|(_, _, _, c)| c == "charlie-backend-name")
        .collect();
    assert_eq!(
        names.len(),
        2,
        "expected the legend entry plus the end label"
    );
    for (x, _, size, content) in names {
        let right = x + est_width(size, &content);
        assert!(
            right <= f64::from(chartgen::WIDTH),
            "the label runs off the canvas (x={x}, est. right edge {right:.0})"
        );
    }
}

#[test]
fn an_end_label_wider_than_the_gutter_cap_is_refused() {
    // Same contract as the legend: document-supplied text either fits or the
    // chart refuses loudly. A name too wide for the capped gutter must never
    // be silently clipped by the viewBox.
    let name = "a-backend-name-so-long-it-cannot-be-labelled";
    let rows: Vec<String> = [1u32, 2, 4]
        .iter()
        .map(|c| {
            scenario(
                "consume_parallel",
                "parallel",
                64,
                *c,
                9_000.0 * f64::from(*c),
            )
        })
        .collect();
    let run = format!(
        r#"{{
          "backend": "{name}", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        rows.join(",")
    );
    let doc = parse(&document(&run));
    match chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light) {
        Err(ChartError::Render(msg)) => assert!(
            msg.contains("end-label"),
            "the refusal must name the end-label gutter: {msg}"
        ),
        other => panic!("an unlabellable name must refuse to render: {other:?}"),
    }
}

#[test]
fn a_refusal_panel_that_cannot_fit_its_band_is_refused() {
    // The dispatch-latency accounting lines used to travel through frame()'s
    // footer, where the caption-block guard counted them; drawn as a free
    // panel block they need the same loud refusal when they outgrow the band
    // the frame guard proves free — never a silent overprint of the footer.
    // 20 long-named backends wrap to ~28 accounting lines (~470px), taller
    // than the whole footer-to-chrome gap this fixture leaves free.
    let runs: Vec<String> = (0..20)
        .map(|i| {
            format!(
                r#"{{
                  "backend": "{}-{i}", "representative": true,
                  "results": [{}], "failures": [], "unsupported": []
                }}"#,
                "x".repeat(148),
                scenario("consume_parallel", "parallel", 64, 1, 5_000.0)
            )
        })
        .collect();
    let doc = parse(&document(&runs.join(",")));
    match chartgen::render_to_string(&doc, Family::DispatchLatency, Mode::Light) {
        Err(ChartError::Render(msg)) => assert!(
            msg.contains("panel"),
            "the refusal must name the panel band: {msg}"
        ),
        other => panic!("an oversized panel block must refuse to render: {other:?}"),
    }
}

// A line-chart row with a subnormal rate (1e-310) used to exercise the log
// axis's "more decades than f64" refusal. Since v6 every rate on a line-chart
// flow's row is re-derived from integer counts over a finite window, so no
// document `validate` accepts can carry one; the refusal stays in the
// renderer as a guard.

#[test]
fn sub_unit_decade_ticks_carry_distinct_labels() {
    // A log floor below 1 is legal (any positive throughput validates), and
    // every sub-0.05 decade used to render as the same "0.0" tick — several
    // distinct decades wearing one wrong label. The floor decade itself is
    // not emitted by the tick generator, so the fixture reaches 1e-8 to put
    // seven sub-unit decades in the interior — deep enough that the decades
    // past six decimals must switch to exponent form ("1e-7") rather than
    // outgrow the ~90px y-label area and clip at the viewBox.
    let rows = [
        scenario("consume_parallel", "parallel", 64, 1, 0.00000002),
        scenario("consume_parallel", "parallel", 64, 2, 0.5),
        scenario("consume_parallel", "parallel", 64, 4, 0.9),
    ];
    let run = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        rows.join(",")
    );
    let doc = parse(&document(&run));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("sub-unit throughput must render");
    // One parse, one predicate: the tick set and the fit loop below must
    // check the same ticks or the two assertions drift apart.
    let band_ticks: Vec<(f64, f64, String)> = texts(&svg)
        .into_iter()
        .filter(|(x, _, _, c)| *x < Y_TICK_BAND_X && tick_shaped(c))
        .map(|(x, _, size, c)| (x, size, c))
        .collect();
    let ticks: Vec<&String> = band_ticks.iter().map(|(_, _, c)| c).collect();
    assert!(
        ticks.iter().any(|t| *t == "0.01"),
        "the 0.01 decade must be labelled as itself, got {ticks:?}"
    );
    assert!(
        ticks.iter().any(|t| *t == "1e-7"),
        "a decade past six decimals must wear exponent form, got {ticks:?}"
    );
    // Every tick must FIT left of the axis, not merely exist: ticks are
    // end-anchored, so the estimated extent runs leftward from x, and a
    // label wider than the y-label area overprints the 16px frame margin
    // and then clips at the viewBox. This is the loud coupling between
    // fmt_count's exponent cutover and the axis geometry — shrink the
    // y-label area and this fails instead of shipping clipped magnitudes.
    // (16.0 is the frame margin, hand-synced like Y_TICK_BAND_X.)
    for (x, size, c) in &band_ticks {
        assert!(
            x - est_width(*size, c) >= 16.0,
            "tick {c:?} extends into the left frame margin (anchor x={x})"
        );
    }
    let mut deduped = ticks.clone();
    deduped.sort();
    deduped.dedup();
    assert_eq!(
        deduped.len(),
        ticks.len(),
        "no two ticks may wear the same label: {ticks:?}"
    );
}

#[test]
fn a_mid_chart_end_label_is_not_displaced_by_a_far_away_gutter_label() {
    // Label deconfliction is geometric: a gutter label and a mid-chart
    // label whose x-extents sit ~700px apart never actually overlap, and
    // displacing the mid-chart one detaches it from its leaderless dot —
    // the reader then hangs the name on whichever other line passes
    // through that y.
    //
    // Byte-determinism makes the probe exact: the label-to-dot anchor offset
    // in a control render (kafka alone near the top, nothing within spacing
    // range) must equal the offset when another series' gutter label sits
    // within the 14px spacing window at a far x.
    let kafka_rows = [
        scenario("consume_parallel", "parallel", 64, 1, 10_000.0),
        scenario("consume_parallel", "parallel", 64, 2, 9_000.0),
    ];
    let kafka = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        kafka_rows.join(",")
    );
    let inmemory = |final_throughput: f64| {
        let rows = [
            scenario("consume_parallel", "parallel", 64, 1, 100.0),
            scenario("consume_parallel", "parallel", 64, 2, 90.0),
            scenario("consume_parallel", "parallel", 64, 4, final_throughput),
        ];
        format!(
            r#"{{
              "backend": "inmemory", "representative": true,
              "results": [{}], "failures": [], "unsupported": []
            }}"#,
            rows.join(",")
        )
    };
    let offset_of = |inmemory_final: f64| -> f64 {
        let doc = parse(&document(&format!(
            "{},{}",
            inmemory(inmemory_final),
            kafka
        )));
        let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
            .expect("chart should render");
        // kafka's endpoint dot: the rightmost r=4 circle in kafka's hue —
        // derived from the palette (fixed slot 1) through the one hex
        // encoding chartgen owns, never a literal that a retune would
        // orphan or a re-spelled encoding that could drift in case.
        let kafka_hex = format!("#{}", chartgen::hex(&Mode::Light.series()[1]));
        let (cx, cy) = circles(&svg)
            .into_iter()
            .filter(|(_, _, r, fill)| *r == 4.0 && *fill == kafka_hex)
            .map(|(cx, cy, _, _)| (cx, cy))
            .fold((f64::MIN, f64::MIN), |acc, (cx, cy)| {
                if cx > acc.0 { (cx, cy) } else { acc }
            });
        assert!(cx > f64::MIN, "kafka's endpoint dot not found");
        // kafka's mid-chart end label: the "kafka" text inside the plot
        // band. The legend copy is excluded by geometry — legend rows sit at
        // y ≈ 74–90, end labels at ≥ plot_top + spacing ≈ 103 — never by
        // emission order, so a draw-order refactor cannot silently point
        // this probe at the legend.
        let label_y = texts(&svg)
            .into_iter()
            .filter(|(x, y, _, c)| c == "kafka" && *x > 350.0 && *y > PLOT_BAND_MIN_Y)
            .map(|(_, y, _, _)| y)
            .next()
            .expect("kafka's end label not found");
        label_y - cy
    };
    // Control: inmemory's gutter label sits hundreds of px below kafka's.
    let control = offset_of(80.0);
    // Probe: inmemory's final point lands within the 14px spacing window of
    // kafka's endpoint — at the far right, in the gutter column.
    let probed = offset_of(9_100.0);
    assert!(
        (control - probed).abs() < f64::EPSILON,
        "the far-away gutter label displaced kafka's mid-chart label \
         (control offset {control}, probed offset {probed})"
    );
}

#[test]
fn every_ink_role_and_series_hue_clears_its_surface() {
    // The palette whitelist proves a render only uses the mode's constants —
    // it cannot catch a typo'd constant itself. This holds the WCAG floor
    // for every ink against the surface it prints on, so a near-surface
    // secondary (invisible captions) fails loudly instead of shipping.
    fn luminance(c: &RGBColor) -> f64 {
        let lin = |v: u8| {
            let v = f64::from(v) / 255.0;
            if v <= 0.04045 {
                v / 12.92
            } else {
                ((v + 0.055) / 1.055).powf(2.4)
            }
        };
        0.2126 * lin(c.0) + 0.7152 * lin(c.1) + 0.0722 * lin(c.2)
    }
    fn contrast(a: &RGBColor, b: &RGBColor) -> f64 {
        let (la, lb) = (luminance(a), luminance(b));
        (la.max(lb) + 0.05) / (la.min(lb) + 0.05)
    }
    for mode in Mode::ALL {
        let (surface, [primary, secondary, muted]) = mode.inks();
        for (role, ink, floor) in [
            ("primary", primary, 7.0),
            ("secondary", secondary, 4.5),
            ("muted", muted, 3.0),
        ] {
            let ratio = contrast(&ink, &surface);
            assert!(
                ratio >= floor,
                "{mode:?} {role} ink contrast {ratio:.2} is under its {floor}:1 floor"
            );
        }
        for (i, hue) in mode.series().iter().enumerate() {
            let ratio = contrast(hue, &surface);
            assert!(
                ratio >= 1.9,
                "{mode:?} series slot {i} contrast {ratio:.2} is under the 1.9:1 mark floor"
            );
        }
        // The pre-blended muted fills are, by construction, the lowest-
        // contrast marks in the system (shape-only and lower-bound bars).
        // Muted is the point — the floor is set to catch invisibility (a
        // typo'd blend lands near 1.0), not to promise full a11y contrast.
        for (i, fill) in mode.muted_fills().iter().enumerate() {
            let ratio = contrast(fill, &surface);
            assert!(
                ratio >= 1.4,
                "{mode:?} muted fill for slot {i} contrast {ratio:.2} is under the 1.4:1 \
                 visibility floor"
            );
        }
    }
}

// ── Redesign diff-review round-2 guards ─────────────────────────────────────

#[test]
fn labels_in_adjacent_columns_are_still_deconflicted() {
    // Round 1's per-column allocator assumed only same-column labels can
    // collide; at 12 categories the column pitch (~66px) is narrower than
    // an 8-char label (72px), so labels anchored in adjacent columns at the
    // same y overprint. Collision is geometry, not column identity: any two
    // labels whose estimated x-extents overlap must keep the 14px vertical
    // spacing.
    let counts: Vec<u32> = (0..12).map(|i| 1u32 << i).collect();
    let series = |backend: &str, upto: usize, v: f64| -> String {
        let rows: Vec<String> = counts[..upto]
            .iter()
            .map(|c| scenario("consume_parallel", "parallel", 64, *c, v))
            .collect();
        format!(
            r#"{{
              "backend": "{backend}", "representative": true,
              "results": [{}], "failures": [], "unsupported": []
            }}"#,
            rows.join(",")
        )
    };
    // rabbitmq ends at category 9, redis at category 10, same throughput —
    // same desired y, overlapping x-extents, different columns.
    let doc = parse(&document(&format!(
        "{},{},{}",
        series("inmemory", 12, 50_000.0),
        series("rabbitmq", 10, 500.0),
        series("redis", 11, 500.0)
    )));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    // One parse; the legend copies are excluded by geometry (legend rows at
    // y ≈ 74–90, end labels inside the plot band ≥ ~103), never by emission
    // order — a draw-order refactor cannot silently point this at a legend
    // row and read row spacing as deconfliction.
    let all_texts = texts(&svg);
    let label_y = |name: &str| -> f64 {
        all_texts
            .iter()
            .filter(|(x, y, _, c)| c == name && *x > 300.0 && *y > PLOT_BAND_MIN_Y)
            .map(|(_, y, _, _)| *y)
            .next()
            .unwrap_or_else(|| panic!("{name}'s end label not found"))
    };
    let dy = (label_y("rabbitmq") - label_y("redis")).abs();
    assert!(
        dy >= 13.0,
        "overlapping-extent labels in adjacent columns must be separated \
         vertically (got {dy:.0}px)"
    );
}

#[test]
fn a_long_name_that_never_enters_the_gutter_does_not_refuse_the_chart() {
    // The gutter is sized (and its cap enforced) only for names it will
    // actually hold. A 26-char backend whose line stops at the first
    // category labels at its endpoint, not in the gutter — refusing the
    // whole chart for it was round 1 overshooting.
    let long_name = "a-backend-name-of-26-chars";
    let short = format!(
        r#"{{
          "backend": "{long_name}", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 5_000.0)
    );
    // inmemory spans consumers 1/2/4 in the headline slice, so the sweep has
    // three categories and the long name's single point sits at the first —
    // never the final, never the gutter.
    let sweep: Vec<String> = [1u32, 2, 4]
        .iter()
        .map(|c| {
            scenario(
                "consume_parallel",
                "parallel",
                64,
                *c,
                10_000.0 * f64::from(*c),
            )
        })
        .collect();
    let inmemory = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        sweep.join(",")
    );
    let doc = parse(&document(&format!("{inmemory},{short}")));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("a long mid-chart name must not refuse the chart");
    for (x, _, size, content) in texts(&svg)
        .into_iter()
        .filter(|(_, _, _, c)| c == long_name)
    {
        let right = x + est_width(size, &content);
        assert!(
            right <= f64::from(chartgen::WIDTH),
            "the mid-chart label must fit the canvas (x={x}, est. right {right:.0})"
        );
    }
}

/// A 12-category consumer sweep: `inmemory` spans every category (and takes
/// the gutter), `long_name` stops mid-chart after `mid_upto` categories.
/// Shared by the flip and neither-side-refusal tests so the fits/flips/
/// refuses boundary they jointly pin is probed against one layout.
fn mid_and_full_sweep(long_name: &str, mid_upto: usize) -> Document {
    let rows = |upto: usize| -> String {
        (0..upto)
            .map(|i| scenario("consume_parallel", "parallel", 64, 1u32 << i, 9_000.0))
            .collect::<Vec<_>>()
            .join(",")
    };
    let ending_mid = format!(
        r#"{{
          "backend": "{long_name}", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        rows(mid_upto)
    );
    let reaching_end = format!(
        r#"{{
          "backend": "inmemory", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        rows(12)
    );
    parse(&document(&format!("{reaching_end},{ending_mid}")))
}

#[test]
fn a_mid_chart_label_that_cannot_fit_rightward_flips_left() {
    // A long name whose line ends deep into a dense sweep cannot extend
    // rightward without crossing the canvas edge; it flips to the left of
    // its endpoint (end-anchored) instead of clipping or refusing.
    let long_name = "a-backend-name-of-26-chars";
    let doc = mid_and_full_sweep(long_name, 11);
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("a fit-by-flip label must not refuse the chart");
    // Read the label's own element so the anchor is visible: a flipped
    // label is end-anchored and its extent runs leftward from x. The
    // legend copy is excluded by geometry (legend rows at y ≈ 74–90, end
    // labels inside the plot band), never by emission order.
    let chunk = svg
        .split("<text ")
        .skip(1)
        .find(|c| {
            c.contains(long_name)
                && svg_attr(c, "x")
                    .and_then(|v| v.parse::<f64>().ok())
                    .is_some_and(|x| x > 200.0)
                && svg_attr(c, "y")
                    .and_then(|v| v.parse::<f64>().ok())
                    .is_some_and(|y| y > PLOT_BAND_MIN_Y)
        })
        .expect("the end label must exist");
    let x: f64 = svg_attr(chunk, "x")
        .and_then(|v| v.parse().ok())
        .expect("label x");
    let size: f64 = svg_attr(chunk, "font-size")
        .and_then(|v| v.parse().ok())
        .expect("label size");
    assert_eq!(
        svg_attr(chunk, "text-anchor").as_deref(),
        Some("end"),
        "a label with no rightward room must flip to end-anchored"
    );
    let left = x - est_width(size, long_name);
    assert!(
        left >= 0.0 && x <= f64::from(chartgen::WIDTH),
        "the flipped label must sit fully on canvas (est. left {left:.0}, x={x})"
    );
}

// ── Redesign diff-review round-3 guards ─────────────────────────────────────

#[test]
fn a_label_fitting_neither_side_of_its_endpoint_is_refused() {
    // A flipped label must clear plot-left — across the y-label band it
    // overprints the axis ticks. A name too wide for either side of its
    // endpoint refuses loudly rather than rendering an unreadable axis.
    // 65 chars ≈ 585 estimated px, ending at category 8 of 12 (px ≈ 639):
    // rightward needs ≤ ~944 and fails (639+8+585); leftward lands the left
    // edge at ≈ 46px — INSIDE the y-tick band but clear of the old canvas
    // bound (16), so this fixture pins the plot-left boundary: a revert to
    // the canvas bound renders across the axis ticks and turns this red.
    // The legend's own budget still fits the name, so the label refusal is
    // the one that fires.
    let long_name = format!("{}xx", "really-".repeat(9));
    let doc = mid_and_full_sweep(&long_name, 9);
    match chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light) {
        Err(ChartError::Render(msg)) => assert!(
            msg.contains("neither side"),
            "the refusal must name the unplaceable label: {msg}"
        ),
        other => panic!("an unplaceable end label must refuse to render: {other:?}"),
    }
}

// ── Offered-load rows (v5) ───────────────────────────────────────────────────

/// A `framework` consume row that ran one rung of the offered-load ladder.
/// `achieved` and `processed_at_end` settle the two verdicts exactly as the
/// harness derives them, so a fixture cannot claim a verdict its numbers
/// refute.
#[allow(clippy::too_many_arguments)]
fn load_scenario(
    flow: &str,
    payload: u64,
    consumers: u32,
    offered: u64,
    achieved: f64,
    processed_at_end: u64,
    throughput: f64,
    p50: f64,
) -> String {
    let published_at_end = (achieved * 10.0) as u64;
    let lag = published_at_end.saturating_sub(processed_at_end);
    let producer_held_rate = achieved >= 0.95 * offered as f64;
    let consumers_kept_up = lag as f64 <= 0.05 * published_at_end as f64;
    let producer_bound = !producer_held_rate && consumers_kept_up;
    let sustained = producer_held_rate && consumers_kept_up;
    format!(
        r#"{{
          "flow": "{flow}", "mode": "parallel", "payload_bytes": {payload},
          "tier": "moderate", "messages": {published_at_end}, "consumers": {consumers},
          "handler": "zero (no-op)", "handler_cost": "framework", "setup_secs": 3.1,
          "throughput_msg_per_sec": {throughput},
          "dispatch_p50_ms": {p50}, "dispatch_p95_ms": {p95}, "dispatch_p99_ms": {p99},
          "e2e_p50_ms": {p50}, "e2e_p95_ms": {p95}, "e2e_p99_ms": {p99},
          "scaling_efficiency": 1.0, "peak_rss_mb": 1.0, "cpu_pct": 100.0,
          "duration_secs": 10.0,
          "method": "offered_load",
          "load": {{
            "offered_msg_per_sec": {offered}, "window_secs": 10, "producers": 4,
            "published": {published_at_end}, "published_at_window_end": {published_at_end},
            "processed_at_window_end": {processed_at_end},
            "achieved_publish_msg_per_sec": {achieved:?}, "lag_at_window_end": {lag},
            "peak_lag": {lag}, "drain_secs": 0.2,
            "producer_bound": {producer_bound}, "sustained": {sustained}
          }}
        }}"#,
        p95 = p50 * 2.0,
        p99 = p50 * 4.0,
    )
}

/// An offered-load row the harness's backlog cap stopped at 2.7 s of a 10 s
/// window: 25 000/s offered and held, 67 500 published, 50 000 processed, so
/// 17 500 of lag (26 %) and not sustained. `backlog_capped` is what makes
/// the short window legitimate; without it the same row is malformed.
fn capped_rung_row(backlog_capped: bool) -> String {
    let flag = if backlog_capped {
        r#""backlog_capped": true,"#
    } else {
        ""
    };
    format!(
        r#"{{
          "flow": "consume_parallel", "mode": "parallel", "payload_bytes": 65536,
          "tier": "moderate", "messages": 67500, "consumers": 1,
          "handler": "zero (no-op)", "handler_cost": "framework", "setup_secs": 3.1,
          "throughput_msg_per_sec": 18518.518518518518,
          "dispatch_p50_ms": 400.0, "dispatch_p95_ms": 800.0, "dispatch_p99_ms": 1600.0,
          "e2e_p50_ms": 400.0, "e2e_p95_ms": 800.0, "e2e_p99_ms": 1600.0,
          "scaling_efficiency": 1.0, "peak_rss_mb": 1.0, "cpu_pct": 100.0,
          "duration_secs": 2.7,
          "method": "offered_load",
          "load": {{
            "offered_msg_per_sec": 25000, "window_secs": 10, "producers": 8,
            "published": 67500, "published_at_window_end": 67500,
            "processed_at_window_end": 50000,
            "achieved_publish_msg_per_sec": 25000.0, "lag_at_window_end": 17500,
            "peak_lag": 17500, "drain_secs": 5.0,
            "producer_bound": false, {flag} "sustained": false
          }}
        }}"#
    )
}

#[test]
fn a_rung_the_backlog_cap_stopped_is_a_valid_row_with_its_shorter_window() {
    // The harness stops a rung's producers once its backlog passes the byte
    // cap and records the window it actually ran, flagged `backlog_capped`.
    // Such a row is a measurement (not sustained, by definition), not a
    // malformed one: the first six-backend document with a capped rung must
    // render rather than be refused.
    let doc = parse(&document(&kafka_ladder_run(&[
        load_scenario(
            "consume_parallel",
            65536,
            1,
            5_000,
            5_000.0,
            50_000,
            5_000.0,
            1.0,
        ),
        capped_rung_row(true),
    ])));
    chartgen::render_to_string(&doc, Family::DispatchLatency, Mode::Light)
        .expect("a capped rung's shorter window is legitimate");
}

#[test]
fn a_short_window_without_the_cap_flag_is_still_malformed() {
    // The flag is the only thing that licenses a short window; a row that
    // simply stopped early is still a document defect.
    let doc = parse(&document(&kafka_ladder_run(&[
        load_scenario(
            "consume_parallel",
            65536,
            1,
            5_000,
            5_000.0,
            50_000,
            5_000.0,
            1.0,
        ),
        capped_rung_row(false),
    ])));
    let err = chartgen::render_to_string(&doc, Family::DispatchLatency, Mode::Light)
        .expect_err("an unflagged short window is refused");
    assert!(
        err.to_string().contains("shorter than the rung"),
        "wrong refusal: {err}"
    );
}

/// A capped row whose consumers kept up: 67 500 published, 67 000 processed,
/// 500 of lag (under the 5 % threshold) with the producer holding the rate.
/// Only the cap makes it not sustained, so this row is what proves the
/// verdict honours the flag.
fn capped_rung_row_kept_up(claimed_sustained: bool) -> String {
    format!(
        r#"{{
          "flow": "consume_parallel", "mode": "parallel", "payload_bytes": 65536,
          "tier": "moderate", "messages": 67500, "consumers": 1,
          "handler": "zero (no-op)", "handler_cost": "framework", "setup_secs": 3.1,
          "throughput_msg_per_sec": 24814.814814814815,
          "dispatch_p50_ms": 40.0, "dispatch_p95_ms": 80.0, "dispatch_p99_ms": 160.0,
          "e2e_p50_ms": 40.0, "e2e_p95_ms": 80.0, "e2e_p99_ms": 160.0,
          "scaling_efficiency": 1.0, "peak_rss_mb": 1.0, "cpu_pct": 100.0,
          "duration_secs": 2.7,
          "method": "offered_load",
          "load": {{
            "offered_msg_per_sec": 25000, "window_secs": 10, "producers": 8,
            "published": 67500, "published_at_window_end": 67500,
            "processed_at_window_end": 67000,
            "achieved_publish_msg_per_sec": 25000.0, "lag_at_window_end": 500,
            "peak_lag": 500, "drain_secs": 0.1,
            "producer_bound": false, "backlog_capped": true, "sustained": {claimed_sustained}
          }}
        }}"#
    )
}

#[test]
fn the_cap_makes_a_rung_not_sustained_even_when_its_consumers_kept_up() {
    // With 500 of lag on 67 500 published the numbers alone would call the
    // rung sustained; the cap says otherwise, as the harness derives it. A
    // row that claims sustained anyway is refused as inconsistent.
    let ok = parse(&document(&kafka_ladder_run(&[
        load_scenario(
            "consume_parallel",
            65536,
            1,
            5_000,
            5_000.0,
            50_000,
            5_000.0,
            1.0,
        ),
        capped_rung_row_kept_up(false),
    ])));
    chartgen::render_to_string(&ok, Family::DispatchLatency, Mode::Light)
        .expect("a capped rung that kept up is not sustained, and renders");
    let inconsistent = parse(&document(&kafka_ladder_run(&[
        load_scenario(
            "consume_parallel",
            65536,
            1,
            5_000,
            5_000.0,
            50_000,
            5_000.0,
            1.0,
        ),
        capped_rung_row_kept_up(true),
    ])));
    let err = chartgen::render_to_string(&inconsistent, Family::DispatchLatency, Mode::Light)
        .expect_err("a capped rung claiming sustained contradicts its own account");
    assert!(
        err.to_string().contains("sustained"),
        "wrong refusal: {err}"
    );
}

fn kafka_ladder_run(rows: &[String]) -> String {
    format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [], "unsupported": []
        }}"#,
        rows.join(",")
    )
}

#[test]
fn the_latency_family_publishes_bars_off_a_sustained_rung_only() {
    // Two rungs at one consumer: the 25k one is sustained (its percentiles
    // are dispatch latency), the 100k one is not (its percentiles are
    // backlog). The bars come from the highest sustained rung.
    let run = kafka_ladder_run(&[
        load_scenario(
            "consume_parallel",
            64,
            1,
            5_000,
            4_990.0,
            49_900,
            4_990.0,
            0.9,
        ),
        load_scenario(
            "consume_parallel",
            64,
            1,
            25_000,
            24_950.0,
            249_000,
            24_900.0,
            0.4,
        ),
        load_scenario(
            "consume_parallel",
            64,
            1,
            100_000,
            99_800.0,
            600_000,
            60_000.0,
            900.0,
        ),
    ]);
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::DispatchLatency, Mode::Light)
        .expect("chart should render");
    assert!(
        svg.contains("kafka at 25k msg/s, 1 consumer"),
        "the caption names the rung the bars come from: {svg}"
    );
    assert!(
        !svg.contains("900"),
        "the unsustained rung's backlog residency is not a bar"
    );
    assert!(
        svg.contains("no bar for inmemory") && svg.contains("corpus-mode"),
        "a backend with only corpus rows is accounted for"
    );
    let (full_size, total) = full_size_rects(&svg);
    assert!(total > full_size, "bars must actually be drawn");
}

#[test]
fn a_load_account_on_a_flow_without_a_producer_is_rejected() {
    let row = load_scenario(
        "consume_parallel",
        64,
        1,
        5_000,
        4_990.0,
        49_900,
        4_990.0,
        0.3,
    )
    .replace(r#""flow": "consume_parallel""#, r#""flow": "dlq_drain""#)
    .replace(r#""setup_secs": 3.1"#, r#""setup_secs": null"#)
    .replace(
        r#""handler_cost": "framework""#,
        r#""handler_cost": "setup_bound""#,
    );
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        kafka_ladder_run(&[row])
    )));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(what.contains("method"), "wrong invariant named: {what}")
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

#[test]
fn a_load_verdict_the_numbers_refute_is_rejected() {
    let row = load_scenario(
        "consume_parallel",
        64,
        1,
        100_000,
        99_800.0,
        600_000,
        60_000.0,
        900.0,
    )
    .replace(r#""sustained": false"#, r#""sustained": true"#);
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        kafka_ladder_run(&[row])
    )));
    match chartgen::validate(&doc) {
        Err(ChartError::MalformedRow { what, .. }) => {
            assert!(
                what.contains("sustained=true"),
                "wrong invariant named: {what}"
            )
        }
        other => panic!("expected MalformedRow, got {other:?}"),
    }
}

// ── Drain rows (v6) ─────────────────────────────────────────────────────────

fn kafka_run_with_failures(rows: &[String], failures: &str) -> String {
    format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{}], "failures": [{failures}], "unsupported": []
        }}"#,
        rows.join(",")
    )
}

#[test]
fn a_drain_document_publishes_drain_rows_and_withholds_rungs() {
    // One drain row makes the document a drain document: its point is the
    // drain's rate, a sustained rung at a higher rate on the same cell is not
    // a candidate, and the in-process run — rungs only — is withheld by name
    // rather than plotted beside a drain on the same axis.
    let run = kafka_ladder_run(&[
        drain_scenario("consume_parallel", 64, 1, 60_000.0, 10.0, 0),
        load_scenario(
            "consume_parallel",
            64,
            1,
            100_000,
            99_800.0,
            998_000,
            99_800.0,
            0.4,
        ),
        // Rungs only at two consumers: no drain, so no point.
        load_scenario(
            "consume_parallel",
            64,
            2,
            100_000,
            99_800.0,
            998_000,
            99_800.0,
            0.4,
        ),
    ]);
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    assert!(svg.contains("60k"), "the drain's rate is the point: {svg}");
    assert!(
        !svg.contains("100k"),
        "the sustained rung must not supply a point in a drain document"
    );
    // The caption wraps at NOTE_WRAP, so the rule is asserted against the
    // text nodes joined rather than the raw SVG: where the line happens to
    // break is not part of the claim.
    let caption = joined_text(&svg);
    assert!(
        caption.contains("drain (inmemory, kafka)")
            && caption.contains("no producer ran in the window"),
        "the caption must state the drain rule: {caption}"
    );
    assert!(
        svg.contains("consume_parallel point"),
        "the caption names the series the rule covers: {svg}"
    );
    assert!(
        !svg.contains("offered-load ladder"),
        "the ladder rule is not the one this chart publishes"
    );
    assert!(
        svg.contains("offered-load rungs only") && svg.contains("consumers 2"),
        "the rung-only cell is withheld by name: {svg}"
    );
}

#[test]
fn a_failed_drain_is_not_masked_by_its_sustained_rung() {
    // Every drain of this run failed, so no drain row exists — the method
    // is still selected off the failures, and the cell is a failed drain,
    // not the ceiling its rung sustained.
    let run = kafka_run_with_failures(
        &[load_scenario(
            "consume_parallel",
            64,
            1,
            25_000,
            24_950.0,
            249_500,
            24_950.0,
            0.3,
        )],
        r#"{ "flow": "consume_parallel", "payload_bytes": 64, "consumers": 1,
             "handler": "zero (no-op)", "method": "drain", "error": "drain stalled" }"#,
    );
    // The in-process run carries rungs only, so the failure alone decides.
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    assert!(
        !svg.contains("25k"),
        "the sustained rung must not stand in for the failed drain"
    );
    assert!(
        svg.contains("a failed drain"),
        "the cell is captioned as a failed drain: {svg}"
    );
}

#[test]
fn the_drain_caption_covers_the_consume_bars_and_leaves_the_fifo_bar_its_own() {
    // Parallel vs sequenced puts a FIFO bar beside the consume bars. FIFO
    // has one method and keeps its lower-bound label; the drain caption names
    // the consume series it covers and nothing else.
    let run = kafka_ladder_run(&[
        drain_scenario("consume_parallel", 64, 1, 60_000.0, 10.0, 12),
        scenario("consume_fifo", "fifo", 64, 1, 4_000.0),
    ]);
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    assert!(svg.contains("drain (inmemory, kafka)"), "{svg}");
    assert!(svg.contains("consume_parallel point"), "{svg}");
    assert!(
        !svg.contains("consume_fifo point"),
        "the FIFO bar is not a drain and must not be described as one: {svg}"
    );
    assert!(
        svg.contains("kafka saw 12 redeliveries"),
        "redeliveries are disclosed: {svg}"
    );
}

/// Every text node of a chart in reading order. A caption sentence wraps
/// across nodes at [`chartgen::NOTE_WRAP`], so a phrase is asserted against
/// this rather than the raw SVG, which would make the assertion a claim
/// about where the line happened to break.
fn joined_text(svg: &str) -> String {
    texts(svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Consumer-axis drain rows for the second backend, all at one rate so the
/// run has a single corpus: `rate` picks whether it matches the in-process
/// run's cell on that axis (10k msg/s over the fixture's 2 s window) or
/// deviates from it.
fn consumer_axis_drains(rate: f64) -> Vec<String> {
    [1u32, 2, 4]
        .into_iter()
        .map(|consumers| drain_scenario("consume_parallel", 64, consumers, rate, 2.0, 0))
        .collect()
}

#[test]
fn one_shared_corpus_is_stated_once_and_never_attributed() {
    // Both backends drained the same corpus — what every published chart
    // renders today, since one matrix pins one corpus. The caption names it
    // once; per-backend attribution here would be noise.
    let run = kafka_ladder_run(&consumer_axis_drains(10_000.0));
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    let caption = joined_text(&svg);
    assert!(
        caption.contains("a corpus of 22k messages"),
        "a shared corpus is stated in the drain sentence: {caption}"
    );
    assert!(
        !caption.contains("corpus differs by backend"),
        "backends that agree are not attributed: {caption}"
    );
}

#[test]
fn a_backend_that_drained_a_smaller_corpus_is_named_in_the_caption() {
    // The deviation this exists for: a backend too slow to drain the pinned
    // corpus in a sane wall clock runs a smaller one. A bare set
    // ("22k / 2.2k") names both sizes and attributes neither, so the reader
    // cannot tell which series had the shorter window — which is the whole
    // difference between a documented deviation and a footnote nobody can
    // apply.
    let run = kafka_ladder_run(&consumer_axis_drains(1_000.0));
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    let caption = joined_text(&svg);
    assert!(
        caption.contains("corpus differs by backend: inmemory 22k; kafka 2.2k"),
        "each backend's corpus is named: {caption}"
    );
    assert!(
        !caption.contains("a corpus of"),
        "the flat sentence must not claim one corpus the backends did not share: {caption}"
    );
    assert!(
        caption.contains("no producer ran in the window"),
        "the drain rule itself still stands: {caption}"
    );
}

#[test]
fn backends_sharing_a_corpus_are_grouped_into_one_caption_entry() {
    // The shape the six-backend rerun actually produces: one matrix pins a
    // corpus for everyone and a single backend deviates because it is too
    // slow to drain the pinned one in a sane wall clock. An entry per backend
    // would restate the pinned size once per backend to say one thing, and
    // the parallel-vs-sequenced slice this note shares a caption block with
    // sits one line under its budget at six backends.
    let shared = ["kafka", "nats", "rabbitmq", "redis"].map(|backend| {
        format!(
            r#"{{ "backend": "{backend}", "representative": true,
                  "results": [{}], "failures": [], "unsupported": [] }}"#,
            consumer_axis_drains(10_000.0).join(",")
        )
    });
    let deviating = format!(
        r#"{{ "backend": "sqs", "representative": true,
              "results": [{}], "failures": [], "unsupported": [] }}"#,
        consumer_axis_drains(1_000.0).join(",")
    );
    let runs = format!("{},{},{}", inmemory_run(true), shared.join(","), deviating);
    let doc = parse(&document(&runs));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    let caption = joined_text(&svg);
    assert!(
        caption.contains(
            "corpus differs by backend: inmemory, kafka, nats, rabbitmq, redis 22k; sqs 2.2k"
        ),
        "backends on one corpus share an entry, the deviation keeps its own: {caption}"
    );
    // The point of grouping is the line it buys back, so the sizes must be
    // stated once each rather than once per backend.
    assert_eq!(
        caption.matches("22k").count(),
        1,
        "the shared corpus is stated once, not once per backend: {caption}"
    );
}

#[test]
fn a_drain_account_the_numbers_refute_is_rejected() {
    let good = drain_scenario("consume_parallel", 64, 1, 60_000.0, 10.0, 0);
    let cases = [
        (
            good.replace(r#""duplicates": 0"#, r#""duplicates": 3"#),
            "duplicates",
        ),
        (
            good.replace(
                r#""throughput_msg_per_sec": 60000"#,
                r#""throughput_msg_per_sec": 70000"#,
            ),
            "derives",
        ),
        (
            good.replace(r#""unique_at_start": 3"#, r#""unique_at_start": 600000"#),
            "already consumed",
        ),
        (
            good.replace(r#""fill_secs": 0.5"#, r#""fill_secs": 0.0"#),
            "fill time",
        ),
    ];
    for (row, invariant) in cases {
        let doc = parse(&document(&format!(
            "{},{}",
            inmemory_run(true),
            kafka_ladder_run(&[row])
        )));
        match chartgen::validate(&doc) {
            Err(ChartError::MalformedRow { what, .. }) => {
                assert!(what.contains(invariant), "wrong invariant named: {what}")
            }
            other => panic!("expected MalformedRow naming {invariant}, got {other:?}"),
        }
    }
}

#[test]
fn the_overhead_chart_names_a_failed_drain_and_a_rung_only_flow_for_what_they_are() {
    // Both cells have rung rows; neither has a chartable row. The first's
    // drain failed, the second never ran one. Neither is a sleeping-handler
    // cell, whatever a zero-handler rung row might look like to the generic
    // arm.
    let rung = |flow: &str| load_scenario(flow, 64, 1, 25_000, 24_950.0, 249_500, 24_950.0, 0.3);
    let batch_rung = load_scenario(
        "consume_batch",
        64,
        1,
        25_000,
        24_950.0,
        249_500,
        24_950.0,
        0.3,
    )
    .replace(
        r#""tier": "moderate","#,
        r#""tier": "moderate", "max_batch_size": 500, "max_batch_age_ms": 200,"#,
    )
    .replace(r#""mode": "parallel""#, r#""mode": "batch""#);
    let run = format!(
        r#"{{
          "backend": "inmemory",
          "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
          "representative": true,
          "results": [{},{},{}],
          "failures": [{{ "flow": "consume_parallel", "payload_bytes": 64, "consumers": 1,
                         "handler": "zero (no-op)", "method": "drain", "error": "drain stalled" }}],
          "unsupported": []
        }}"#,
        rung("consume_parallel"),
        batch_rung,
        scenario("publish_single", "parallel", 64, 1, 50_000.0),
    );
    let doc = parse(&document(&run));
    let svg = chartgen::render_to_string(&doc, Family::FrameworkOverhead, Mode::Light)
        .expect("chart should render");
    let caption = texts(&svg)
        .into_iter()
        .map(|(_, _, _, t)| t)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        caption.contains("failed to run") && caption.contains("consume_parallel"),
        "the failed drain is a failed cell: {caption}"
    );
    assert!(
        caption.contains("offered-load rungs only") && caption.contains("consume_batch"),
        "the rung-only cell is named as such: {caption}"
    );
    assert!(
        !caption.contains("sleeping-handler"),
        "a zero-handler rung is not a sleeping-handler row: {caption}"
    );
}

#[test]
fn a_rate_the_counts_refute_is_rejected_on_rungs_and_drains() {
    let rung = load_scenario(
        "consume_parallel",
        64,
        1,
        25_000,
        24_950.0,
        249_500,
        24_950.0,
        0.3,
    );
    let drain = drain_scenario("consume_parallel", 64, 1, 60_000.0, 10.0, 0);
    let cases = [
        (
            rung.replace(
                r#""throughput_msg_per_sec": 24950"#,
                r#""throughput_msg_per_sec": 30000"#,
            ),
            "claims 30000.0 msg/s",
        ),
        (
            rung.replace(
                r#""achieved_publish_msg_per_sec": 24950.0"#,
                r#""achieved_publish_msg_per_sec": 26000.0"#,
            ),
            "achieved publish rate",
        ),
        (
            rung.replace(
                r#""processed_at_window_end": 249500"#,
                r#""processed_at_window_end": 249600"#,
            ),
            "counts do not add up",
        ),
        (
            rung.replace(r#""messages": 249500"#, r#""messages": 249400"#),
            "not the row's messages",
        ),
        (
            drain.replace(r#""messages": 666670"#, r#""messages": 666660"#),
            "not the row's messages",
        ),
    ];
    for (row, invariant) in cases {
        let doc = parse(&document(&format!(
            "{},{}",
            inmemory_run(true),
            kafka_ladder_run(&[row])
        )));
        match chartgen::validate(&doc) {
            Err(ChartError::MalformedRow { what, .. }) => {
                assert!(what.contains(invariant), "wrong invariant named: {what}")
            }
            other => panic!("expected MalformedRow naming {invariant}, got {other:?}"),
        }
    }
}

#[test]
fn a_method_that_disagrees_with_its_account_is_rejected() {
    // A drain account under an offered-load method, a rung without a method,
    // a method on a flow measured one way only, and a failure of a consume
    // flow that names no method: each is a row the harness cannot write.
    let drain = drain_scenario("consume_parallel", 64, 1, 60_000.0, 10.0, 0);
    let rung = load_scenario(
        "consume_parallel",
        64,
        1,
        25_000,
        24_950.0,
        249_500,
        24_950.0,
        0.3,
    );
    let cases = [
        (
            kafka_ladder_run(&[
                drain.replace(r#""method": "drain""#, r#""method": "offered_load""#)
            ]),
            "disagrees",
        ),
        (
            kafka_ladder_run(&[rung.replace(r#""method": "offered_load","#, "")]),
            "no method",
        ),
        (
            kafka_ladder_run(&[scenario("consume_fifo", "fifo", 64, 1, 4_000.0)
                .replace(r#""handler_cost""#, r#""method": "drain", "handler_cost""#)]),
            "measured one way only",
        ),
        (
            kafka_run_with_failures(
                &[],
                r#"{ "flow": "consume_parallel", "payload_bytes": 64, "consumers": 1,
                     "handler": "zero (no-op)", "error": "x" }"#,
            ),
            "records no method",
        ),
    ];
    for (run, invariant) in cases {
        let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
        match chartgen::validate(&doc) {
            Err(ChartError::MalformedRow { what, .. }) => {
                assert!(what.contains(invariant), "wrong invariant named: {what}")
            }
            other => panic!("expected MalformedRow naming {invariant}, got {other:?}"),
        }
    }
}

#[test]
fn a_cell_with_rungs_only_is_withheld_and_never_plotted() {
    // Sustained or producer-bound, a rung's window contains the harness's own
    // producer, so it never supplies an absolute point; the cell says so.
    let run = kafka_ladder_run(&[
        load_scenario(
            "consume_parallel",
            64,
            1,
            25_000,
            24_950.0,
            249_500,
            24_950.0,
            0.3,
        ),
        load_scenario(
            "consume_parallel",
            64,
            1,
            100_000,
            40_000.0,
            400_000,
            40_000.0,
            0.3,
        ),
    ]);
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    assert!(
        !svg.contains("25k") && !svg.contains("40k"),
        "a rung is never a point: {svg}"
    );
    assert!(
        svg.contains("offered-load rungs only") && svg.contains("consumers 1"),
        "the cell is withheld by name: {svg}"
    );
    assert!(!svg.contains("offered-load ladder"), "{svg}");
}

// ── Caption line budget: notes that must not wrap ───────────────────────────

#[test]
fn the_shape_only_fifo_lower_bound_note_fits_one_caption_line() {
    // `parallel-vs-sequenced` is the family with the least caption headroom,
    // and on a six-backend document its 64 KiB slice ran at 20 of a 21-line
    // budget — one redelivery anywhere in the slice adds `drain_notes`'
    // "redeliveries counted once" line and takes it to 21/21, after which any
    // further note makes `frame()` refuse and write *no* charts at all.
    //
    // This note and its representative twin state one concept in two entries
    // because a shape-only bar's height is normalised, so it cannot carry the
    // "at least the bar shown" bound. They stay separate on purpose — see
    // `a_shape_only_bar_carries_no_value_and_no_absolute_bound`, which guards
    // sqs against the absolute claim — so the line is bought by wording, not
    // by merging them and walking the bound back in a trailing clause.
    let run = format!(
        r#"{{
          "backend": "sqs", "representative": false,
          "broker": {{ "name": "LocalStack", "version": "x", "deployment": "localstack" }},
          "results": [{},{}], "failures": [],
          "unsupported": [{{ "flow": "consume_batch", "reason": "no batch on sqs" }}]
        }}"#,
        scenario("consume_parallel", "parallel", 64, 1, 900.0),
        scenario("consume_fifo", "fifo", 64, 1, 400.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");

    assert!(
        svg.contains(
            "sqs / sequenced (fifo): lower bound from a window mixing setup and drain; \
             shape only, so its height is not the bound"
        ),
        "the shape-only lower-bound note must stay on one caption line: {svg}"
    );
}

#[test]
fn the_short_window_note_fits_one_caption_line() {
    // Same budget, same family. A backend whose every window in the slice is
    // under the publishable floor is captioned rather than dropped, and that
    // caption sits in the block that has the least room to spare.
    let run = format!(
        r#"{{
          "backend": "kafka", "representative": true,
          "results": [{},{},{}], "failures": [], "unsupported": []
        }}"#,
        scenario_with_window(
            "consume_parallel",
            "parallel",
            64,
            1,
            9_000.0,
            "setup_bound",
            0.4
        ),
        scenario_with_window("consume_batch", "batch", 64, 1, 9_500.0, "setup_bound", 0.4),
        scenario("consume_fifo", "fifo", 64, 1, 4_000.0)
    );
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");

    assert!(
        svg.contains(
            "measured, but every window under 1 s — too short to publish as a rate, \
             even a lower bound"
        ),
        "the short-window note must stay on one caption line: {svg}"
    );
}

// ── Caption line budget: the headroom itself ────────────────────────────────

/// The x every caption line is drawn at (`GUTTER`) and the ceiling that
/// separates the caption's font size from the title's and the subtitle's.
///
/// A hand-synced copy like [`Y_TICK_BAND_X`]: chartgen draws the caption at
/// `GUTTER` in `FOOT_PX` and scales a declared px by 1/1.24 on the way into
/// the SVG, so the caption lands at ~12.1 px against the subtitle's ~14.5 and
/// the title's ~21. The title and subtitle share the gutter x, so the size is
/// what separates them; no other text in the frame is drawn at this x.
const CAPTION_X: f64 = 24.0;
const CAPTION_PX_CEILING: f64 = 13.0;

/// The number of lines `frame()` drew into the caption block.
fn caption_lines(svg: &str) -> usize {
    texts(svg)
        .into_iter()
        .filter(|(x, _, size, _)| *x == CAPTION_X && *size < CAPTION_PX_CEILING)
        .count()
}

/// The canvas height `frame()` settled on, as the SVG root declares it.
///
/// Since `52e27b1` a caption up to [`chartgen::MAX_CAPTION_GROWTH_LINES`] over
/// budget is not refused — the canvas grows by exactly the lines it needs. So
/// a render returning `Ok` no longer says the caption fit the budget, and this
/// is what distinguishes the two: a height past `HEIGHT` means the budget was
/// already gone and the growth allowance paid for it.
fn canvas_height(svg: &str) -> f64 {
    let root = svg.split('>').next().unwrap_or_default();
    svg_attr(root, "height")
        .and_then(|v| v.parse().ok())
        .expect("the svg root declares its height")
}

/// One row of the `parallel-vs-sequenced` 64 KiB slice.
///
/// Method-measured flows get a drain account deriving exactly `throughput`
/// (`duplicates` redeliveries folded in); the barrier-less `consume_fifo`
/// carries no method, as the harness emits it.
#[allow(clippy::too_many_arguments)]
fn slice_row(
    flow: &str,
    mode: &str,
    throughput: f64,
    duration_secs: f64,
    duplicates: u64,
    batch: Option<(u64, u64)>,
    cost: &str,
) -> String {
    let batch_knobs = match batch {
        Some((size, age)) => format!(r#""max_batch_size": {size}, "max_batch_age_ms": {age},"#),
        None => String::new(),
    };
    let (messages, method_and_drain, duration_secs, setup_secs) = if METHOD_FLOWS.contains(&flow) {
        let (corpus, account, secs) = drain_account_json(throughput, duration_secs, duplicates);
        (corpus, account, secs, "0.4")
    } else {
        (5000, String::new(), duration_secs, "null")
    };
    format!(
        r#"{{
          "flow": "{flow}", "mode": "{mode}", "payload_bytes": 65536,
          "tier": "moderate", "messages": {messages}, "consumers": 1,
          "handler": "zero (no-op)", "handler_cost": "{cost}", "setup_secs": {setup_secs},
          {batch_knobs}
          {method_and_drain}
          "throughput_msg_per_sec": {throughput},
          "dispatch_p50_ms": 1.5, "dispatch_p95_ms": 4.0, "dispatch_p99_ms": 9.0,
          "e2e_p50_ms": 1.5, "e2e_p95_ms": 4.0, "e2e_p99_ms": 9.0,
          "scaling_efficiency": 1.0, "peak_rss_mb": 1.0, "cpu_pct": 100.0,
          "duration_secs": {duration_secs:?}
        }}"#
    )
}

/// The six-backend shape CAF-889's rerun produces, at the payload the
/// `parallel-vs-sequenced` family's tightest slice reads.
///
/// Every caption entry that slice carries in the real document is present:
/// the grouped fifo lower bound and sqs's shape-only variant of it, the mode
/// note, in-memory's unpublishable window, its declared batch hole, the two
/// batch-knob groups (sqs clamps to `ReceiveMessage`'s 10), the drain rule,
/// the per-backend corpus deviation, the supervisor alias, a recorded
/// failure and the three provenance lines.
///
/// `duplicates` redeliveries on one backend add `drain_notes`' "redeliveries
/// counted once" line — the ordinary outcome (RabbitMQ redelivering on an
/// unacked channel, SQS re-driving past a visibility timeout) that this
/// slice had no room for before `df0d954`.
///
/// `extra_note_rows` rows carry a flow this chart does not know. Such a row
/// contributes no bar, no series and no legend row — it moves the caption's
/// height and nothing else the budget is computed from — so it is how this
/// test adds "two further notes" without perturbing the layout it is
/// measuring.
fn six_backend_slice(duplicates: u64, extra_note_rows: usize) -> String {
    let mut runs = vec![format!(
        r#"{{ "backend": "inmemory",
              "broker": {{ "name": "in-process", "version": "n/a", "deployment": "in-process" }},
              "representative": true, "results": [{},{}], "failures": [],
              "unsupported": [{{ "flow": "consume_batch", "reason": "run_batch is Kafka-only" }}] }}"#,
        slice_row(
            "consume_parallel",
            "parallel",
            9_000.0,
            0.4,
            0,
            None,
            "setup_bound"
        ),
        slice_row("consume_fifo", "fifo", 4_000.0, 2.0, 0, None, "setup_bound"),
    )];
    for (i, backend) in ["kafka", "nats", "rabbitmq", "redis"].iter().enumerate() {
        // One backend records the redeliveries; the drain note names it.
        let duplicates = if i == 0 { duplicates } else { 0 };
        runs.push(format!(
            r#"{{ "backend": "{backend}", "representative": true,
                  "results": [{},{},{}], "failures": [], "unsupported": [] }}"#,
            slice_row(
                "consume_parallel",
                "parallel",
                9_000.0,
                2.0,
                duplicates,
                None,
                "framework"
            ),
            slice_row(
                "consume_batch",
                "batch",
                9_500.0,
                2.0,
                0,
                Some((500, 200)),
                "framework"
            ),
            slice_row("consume_fifo", "fifo", 4_000.0, 2.0, 0, None, "setup_bound"),
        ));
    }
    let mut sqs_rows = vec![
        slice_row("supervisor", "parallel", 900.0, 2.0, 0, None, "framework"),
        slice_row(
            "consume_batch",
            "batch",
            950.0,
            2.0,
            0,
            Some((10, 200)),
            "framework",
        ),
        slice_row("consume_fifo", "fifo", 400.0, 2.0, 0, None, "setup_bound"),
    ];
    for k in 0..extra_note_rows {
        // Long enough that the note naming it wraps: one such row is the two
        // further caption lines the acceptance criterion asks for, and the
        // test asserts that growth rather than trusting this length.
        let flow = format!("unknown_flow_{k}_{}", "x".repeat(96));
        sqs_rows.push(slice_row(
            &flow,
            "parallel",
            100.0,
            2.0,
            0,
            None,
            "setup_bound",
        ));
    }
    runs.push(format!(
        r#"{{ "backend": "sqs", "representative": false,
              "broker": {{ "name": "LocalStack", "version": "x", "deployment": "localstack" }},
              "results": [{}],
              "failures": [{{ "flow": "consume_parallel", "mode": "parallel",
                              "payload_bytes": 65536, "tier": "moderate", "messages": 1000,
                              "consumers": 1, "handler": "zero (no-op)", "method": "drain",
                              "error": "timeout after 60s" }}],
              "unsupported": [] }}"#,
        sqs_rows.join(",")
    ));
    document(&runs.join(","))
}

/// Renders the tightest slice, turning a refusal into a failure that names
/// the arithmetic — `frame()`'s message carries both the lines used and the
/// budget, which is the whole diagnosis.
fn render_tightest_slice(doc: &Document) -> String {
    let chart = chartgen::Chart {
        family: Family::ParallelVsSequenced,
        payload: 65536,
    };
    chartgen::render_chart_to_string(doc, chart, Mode::Light)
        .unwrap_or_else(|e| panic!("the tightest slice must render: {e}"))
}

#[test]
fn the_tightest_slice_keeps_two_caption_lines_spare_at_six_backends() {
    // The budget itself, not a wording. `0e5f930`'s refusal arrives at the
    // chart step — hours after the measurement run that caused it, at the end
    // of a six-backend evening, with nothing published — so the margin has to
    // be asserted while it still exists rather than discovered by a run that
    // writes no charts.
    //
    // Asserting the margin rather than a sentence is deliberate: the two
    // notes `df0d954` reworded onto one line each are guarded above by their
    // text, which fails when someone rewords them. This fails when the budget
    // is next *approached*, whatever spends it — a seventh backend, a new
    // note, a wider corpus deviation — which is the failure the wording tests
    // cannot see coming.
    let doc = parse(&six_backend_slice(12, 0));
    let svg = render_tightest_slice(&doc);
    let used = caption_lines(&svg);

    // The slice must fit the budget on the base canvas. `52e27b1` landed the
    // growth allowance between this test's branch point and its merge, which
    // silently dissolved the property the test was written to hold: with a
    // caption up to `MAX_CAPTION_GROWTH_LINES` over budget absorbed by a
    // taller canvas, "it still rendered" became true whether the headroom
    // existed or not. Spending the allowance is the budget being gone, not
    // headroom, so the height is asserted rather than the `Ok`.
    assert_eq!(
        canvas_height(&svg),
        f64::from(chartgen::HEIGHT),
        "the tightest slice must seat its caption within the budget, not by growing the canvas"
    );

    // The fixture is the tight case, not the comfortable one: a document
    // whose backends all drained cleanly is a line shorter and would prove
    // less than it appears to.
    assert!(
        joined_text(&svg).contains("redeliveries counted once"),
        "the fixture must be the redelivery case this margin is measured against: {svg}"
    );

    // Two further notes still render. `render_tightest_slice` panics with
    // `frame()`'s own "(N lines) … budget is B lines" if they do not.
    let padded = parse(&six_backend_slice(12, 1));
    let padded_svg = render_tightest_slice(&padded);

    // The two lines of headroom the criterion asks for: the further notes seat
    // inside the budget too, on the same base canvas. This is the assertion
    // that fails when the budget is next approached — whatever spends it — and
    // it fails while the margin still exists, which is the whole point of
    // asserting the margin rather than a sentence.
    assert_eq!(
        canvas_height(&padded_svg),
        f64::from(chartgen::HEIGHT),
        "two further caption lines must fit the budget, leaving the growth allowance unspent"
    );

    // Without this the test would pass vacuously if the padding ever stopped
    // adding lines — it would prove the same document renders twice.
    assert_eq!(
        caption_lines(&padded_svg),
        used + 2,
        "the padding must add exactly two caption lines for this to prove two lines of headroom"
    );
}

// ── Drainless backends: ladder-only consume cells ───────────────────────────

/// A `nats-core` run as its harness writes it: no drain row anywhere, a
/// sustained 64 B rung at one consumer, and the three declared holes.
fn nats_core_ladder_run() -> String {
    format!(
        r#"{{
          "backend": "nats-core", "representative": true,
          "results": [{}],
          "failures": [],
          "unsupported": [
            {{ "flow": "consumer_group", "reason": "NatsCore does not implement HasCoordinatedGroups" }},
            {{ "flow": "consume_fifo", "reason": "sequenced consumption is not supported on NatsCore" }},
            {{ "flow": "dlq_drain", "reason": "core NATS keeps no dead letter for later" }}
          ]
        }}"#,
        load_scenario(
            "consume_parallel",
            64,
            1,
            25_000,
            24_950.0,
            249_500,
            24_950.0,
            0.7,
        )
    )
}

#[test]
fn a_drainless_backends_ladder_cells_are_captioned_as_by_design() {
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        nats_core_ladder_run()
    )));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    assert!(!svg.contains("25k"), "a rung is never a point: {svg}");
    assert!(
        svg.contains("nats-core (no drain)"),
        "the legend names why there is no line: {svg}"
    );
    assert!(
        svg.contains("by design") && svg.contains("dispatch-latency chart"),
        "the caption says the missing drain is the design: {svg}"
    );
    assert!(
        !svg.contains("no drain row)"),
        "the generic rungs-only wording reads as a lost drain: {svg}"
    );
}

#[test]
fn a_drainless_backends_parallel_bar_is_captioned_not_called_a_gap() {
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        nats_core_ladder_run()
    )));
    let svg = chartgen::render_to_string(&doc, Family::ParallelVsSequenced, Mode::Light)
        .expect("chart should render");
    assert!(svg.contains("by design"), "{svg}");
    assert!(
        svg.contains("sequenced consumption is not supported on NatsCore"),
        "the fifo hole keeps its declared reason: {svg}"
    );
}

#[test]
fn a_drainless_backends_sustained_rung_is_a_latency_bar() {
    let doc = parse(&document(&format!(
        "{},{}",
        inmemory_run(true),
        nats_core_ladder_run()
    )));
    let svg = chartgen::render_to_string(&doc, Family::DispatchLatency, Mode::Light)
        .expect("chart should render");
    assert!(
        svg.contains("nats-core at 25k msg/s, 1 consumer"),
        "the rung the bars come from is named: {svg}"
    );
}

#[test]
fn a_draining_backends_rungs_only_cell_keeps_the_generic_caption() {
    // The by-design wording is the drainless backends' alone: anywhere else
    // a cell with rungs and no drain row lost its drain.
    let run = kafka_ladder_run(&[load_scenario(
        "consume_parallel",
        64,
        1,
        25_000,
        24_950.0,
        249_500,
        24_950.0,
        0.3,
    )]);
    let doc = parse(&document(&format!("{},{}", inmemory_run(true), run)));
    let svg = chartgen::render_to_string(&doc, Family::ThroughputVsConsumers, Mode::Light)
        .expect("chart should render");
    assert!(svg.contains("no drain row)"), "{svg}");
    assert!(!svg.contains("by design"), "{svg}");
    assert!(svg.contains("kafka (withheld)"), "{svg}");
}
