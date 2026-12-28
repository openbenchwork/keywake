# Gate — keywake (retroactive, proposal batch 02 §2)

This file defines the pre-registered, locally checkable gate for the existing
public repository `openbenchwork/keywake`, retroactively derived from
`proposals/batch-02-codex.md` §2 Keywake ("Success and kill criteria", lines
165–179) under `proposals/GATE_PROTOCOL.md` ("Note on earlier batches").

The gate is evaluated by `experiments/check_gate.py`, which recomputes every
observed value from the checked-in evidence files (and one live cold-CLI
timing measurement for S5) and writes `reports/gate.json`. No observed outcome
is hardcoded.

## Derivation from the proposal

The proposal's five **Success by week 4** clauses are all locally measurable
and are kept with their original thresholds, without weakening. The three
**Kill if** clauses are mapped to local checks below. The proposal's
"Distribution and publication" paragraph (standalone CLI, container action,
targeting KafkaJS/librdkafka/Kafka Connect/stream-processing maintainers) and
the publication/novelty confidence narrative are not success or kill criteria
and are excluded; no gate criterion depends on external maintainers, upstream
issues/PRs, users, stars, downloads or third-party adoption.

| Gate id | Proposal clause | Threshold (unchanged) | Evidence and recomputation |
|---|---|---|---|
| `S1_100k_keys_8_partition_counts` | "Exercise 100,000 deterministic keys across at least eight partition counts." | `keys >= 100000`, `distinct partition_counts >= 8`, `corpus_total == keys`, every `implementation × partition_count` grid cell has a result row, and every row reports `deterministic_results == keys`. | `reports/benchmark_100k.json`: reads `keys`, `corpus`, `implementations`, `partition_counts` and `results` rows; counts distinct counts, grid coverage and deterministic rows. |
| `S2_documented_client_edge_cases` | "Reproduce the documented KafkaJS migration and librdkafka edge cases." | KafkaJS: `kafkajs-2.0-legacy-to-default.json` is `hazard` with ≥1 identical-bytes ineffective tombstone caused by `partitioner_changed`, and the 100k benchmark shows `kafkajs.legacy` mismatch rate vs `java.default` > 0 at 12 partitions. librdkafka #4510: `edge_cases.json` shows `consistent_random` empty key indeterminate + probe-varied, `murmur2_random` empty key deterministic + probe-stable, both null keys indeterminate + probe-varied, and the empty-key migration fixture is `indeterminate` with `nondeterministic_routing`. | `reports/fixture_results.json`, `reports/benchmark_100k.json`, `reports/edge_cases.json`; mismatch rate is recomputed as `mismatches_vs_java_default / keys`. |
| `S3_three_independent_tombstone_causes` | "Demonstrate at least three independent causes of ineffective tombstones." | At least 3 distinct `tombstone_causes` labels across keys with `tombstone_outcome == "ineffective"` in live fixture reports, each backed by at least one key whose old value provably survives compaction (`compacted_old_value_survives == true` and `tombstone_compaction.old_value_survives == true`). | `reports/fixture_results.json`: scans all fixture reports and counts distinct cause labels per ineffective tombstone key. |
| `S4_reference_vectors_match` | "Match upstream deterministic partition results on every reference vector." | `confluent_rows >= 4`, `recorded_vectors >= 25`, ≥2 partition counts, and zero mismatches when recomputing key bytes, recorded hashes, CRC32/FNV-1a, Confluent table values, and every deterministic implementation's recorded partition for every vector. | `fixtures/vectors/reference_vectors.json`: re-encodes each logical key with the local encoders; recomputes Murmur2/CRC32/FNV-1a and deterministic partition formulas for Java-compatible, CRC32, FNV-1a and legacy families (the recorded legacy hash is used for legacy partitions); recomputes the 4 published Confluent rows. Live re-execution of all 1,057 recorded vector checks against the pinned drivers remains in `keywake verify-vectors` and the CI live job. |
| `S5_minimal_fixture_under_5s` | "Produce a minimal failing migration fixture in under five seconds after startup." | `fixture_results.json` contains a minimal failing fixture (`minimized_keys == 1`, verdict `hazard`) **and** a fresh cold CLI process evaluating `kafkajs-2.0-legacy-to-default.json` exits 1, reports `hazard` with cause `partitioner_changed`, minimized keys == 1, and completes in `< 5.0 s` from process start. | `reports/fixture_results.json` plus a live subprocess run (`python -m keywake.cli check … --format json`) against the pinned runtime. This is the only live timing value; it is recorded in `reports/gate.json` and re-measured by `--check`. |

### Kill criteria (locally detectable)

| Gate id | Proposal clause | Local detection |
|---|---|---|
| `K1_existing_tool_covers_workflow` | "Existing tooling already compares actual producer implementations and compacted outcomes." | Reads the checked-in prior-art section of `reports/findings.md`. The kill is **not triggered** only if that review lists ≥3 sources and explicitly states adjacent tools do not cover compaction/upstream-implementation comparison (the checked-in review lists 7 sources including `hellpuffyt/partitionproof` and documents its gaps). Missing or thin prior-art evidence conservatively triggers the kill (fail-closed). This is a bounded local check of the recorded prior-art survey, not a live web search. |
| `K2_findings_collapse_to_crc32_murmur2` | "All useful findings collapse into the familiar CRC32-versus-Murmur2 distinction." | Recomputes distinct ineffective-tombstone causes from `reports/fixture_results.json`; the kill is triggered unless there are ≥2 causes beyond `partitioner_changed`, KafkaJS legacy mismatch > 0 at 12 partitions (`benchmark_100k.json`), and the librdkafka #4510 empty-key reproduction (`edge_cases.json`). |
| `K3_serializer_needs_external_infrastructure` | "Serializer behaviour cannot be reproduced accurately without external infrastructure." | Re-encodes all recorded Avro reference vectors and the Avro schema-ID-bump fixture keys with the local offline encoder (`keywake.keys.encode_key`) and compares against checked-in `key_hex` / fixture result bytes. The kill is triggered unless every Avro vector and fixture key is reproduced without any Schema Registry or broker. |

## Evidence and fail-closed rules

`experiments/check_gate.py` hashes and parses these evidence files (all paths
are relative to the repository root; all are included in `reports/gate.json`
under `evidence.files` with SHA-256):

- `reports/benchmark_100k.json`
- `reports/fixture_results.json`
- `reports/edge_cases.json`
- `reports/findings.md`
- `fixtures/vectors/reference_vectors.json`
- all `fixtures/migrations/*.json` (9 fixtures, listed explicitly as required)

Fail-closed behaviour:

- Any missing, unreadable or malformed evidence file causes the affected
  success criteria to fail, marks the evaluation `fail_closed_triggered: true`,
  records the missing file in `evidence.missing` / `errors`, sets
  `gate_passed: false`, still writes `reports/gate.json`, and exits non-zero.
- Any error evaluating a kill criterion conservatively sets that kill
  criterion's `triggered: true` (cannot rule out a kill).
- `reports/gate.json` is considered fresh only when every evidence SHA-256 and
  every recomputed field matches a fresh `experiments/check_gate.py --check`
  run. The only volatile field excluded from the stored-value comparison is
  S5's `elapsed_seconds`; `--check` still re-measures the cold CLI live and
  requires both the fresh and stored elapsed values to be valid and `< 5.0 s`.
- Tampering with evidence or `reports/gate.json` (including a stale evidence
  hash, criterion result, flag or threshold) fails `--check`.

## Commands

```bash
uv run python experiments/check_gate.py          # recompute and write reports/gate.json
uv run python experiments/check_gate.py --check  # verify freshness (live S5 timing)
uv run pytest tests/test_gate.py -q              # freshness/tamper/missing tests
```

CI runs `uv run python experiments/check_gate.py --check` in the `live` job
after building the pinned runtime (S5 needs the Node/KafkaJS runtime), and
runs `tests/test_gate.py` in both the offline `unit` job and full `live` job.
The `live` job also continues to run `keywake verify-vectors`, the full test
suite and deterministic report regeneration.

## Honest limits

- The checked-in evidence was generated with the pinned offline drivers and no
  broker/Schema Registry; compaction is a deterministic eventual-state model,
  not a running log cleaner (see `docs/methodology.md`).
- S4's offline gate check recomputes deterministic partition families from the
  checked-in vectors; actual live-driver matching is enforced by the CI live
  job's `keywake verify-vectors` and live tests.
- S5's timing is host/CI-dependent; the threshold is the proposal's `< 5 s`, and
  the checked-in report currently measures well under one second on the
  development host and CI.
- K1 is a bounded local prior-art review check, not a guarantee against
  unknown external tools; the proposal's novelty search was bounded and is
  documented in `reports/findings.md`.
- The gate thresholds are not weakened by the retroactive pass: 100,000 keys,
  ≥8 partition counts, all documented edge cases, ≥3 independent causes, every
  reference vector, and `< 5 s` remain required. The gate passes only when all
  five success criteria pass, no kill criterion is triggered, and no
  fail-closed condition occurs.
