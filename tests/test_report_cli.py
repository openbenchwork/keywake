from __future__ import annotations

import csv
import io
import json
import os

import pytest

from keywake import __version__
from keywake.cli import main
from keywake.config import parse_config
from keywake.migration import check_migration
from keywake.report import (
    CSV_COLUMNS,
    render_csv,
    render_json,
    render_markdown,
    render_report,
    render_text,
)
from keywake.workers import Drivers


@pytest.fixture(scope="module")
def ref_drivers():
    d = Drivers()
    yield d
    d.close()


def ref_config(new_partitioner="ref.crc32_consistent", keys=None):
    return parse_config(
        {
            "name": "ref-demo",
            "description": "reference partitioners only",
            "topic": "customers",
            "old": {
                "producer": "ref old",
                "partitioner": "ref.murmur2",
                "partitions": 6,
                "encoder": {"encoding": "utf8"},
            },
            "new": {
                "producer": "ref new",
                "partitioner": new_partitioner,
                "partitions": 6,
                "encoder": {"encoding": "utf8"},
            },
            "keys": keys or [{"id": "my_key_1", "value": "my_key_1"}],
        }
    )


def test_text_report_matches_proposal_example_shape(ref_drivers):
    report = check_migration(ref_config(), ref_drivers)
    full = {"tool": {"name": "keywake", "version": __version__}, **report}
    text = render_text(full)
    assert "Logical key          my_key_1" in text
    assert "Old partition        0 (ref.murmur2, 6 partitions)" in text
    assert "New partition        2 (ref.crc32_consistent, 6 partitions)" in text
    assert "Serialized bytes     identical" in text
    assert "Tombstone effective  NO" in text
    assert "Cause                partitioner changed" in text
    assert "Verdict              HAZARD (1/1 keys hazardous)" in text
    assert "Minimized fixture    1 key(s): my_key_1" in text
    # ordering: the example's fields appear in a stable human-readable order
    lines = text.splitlines()
    prefixes = ("Logical key", "Old partition", "New partition", "Serialized bytes", "Tombstone effective", "Cause ")
    positions = [next(i for i, line in enumerate(lines) if line.startswith(prefix)) for prefix in prefixes]
    assert positions == sorted(positions)


def test_json_report_is_serializable_and_contains_all_sections(ref_drivers):
    report = check_migration(ref_config(), ref_drivers)
    parsed = json.loads(render_json({"tool": {"name": "keywake", "version": __version__}, **report}))
    assert parsed["verdict"] == "hazard"
    assert parsed["minimized"]["verdict"] == "hazard"
    assert parsed["partitioners"][0]["impl"] == "ref.murmur2"
    assert parsed["keys"][0]["tombstone_outcome"] == "ineffective"
    assert parsed["old"]["encoder_description"] == "utf8"
    assert parsed["summary"]["cause_counts"] == {"partitioner_changed": 1}


def test_csv_report_columns_and_row_values(ref_drivers):
    report = check_migration(
        ref_config(keys=[{"id": "my_key_1", "value": "my_key_1"}, {"id": "k2", "value": "customer-42"}]),
        ref_drivers,
    )
    rows = list(csv.DictReader(io.StringIO(render_csv(report))))
    assert tuple(rows[0].keys()) == tuple(CSV_COLUMNS)
    assert len(rows) == 2
    assert rows[0]["id"] == "my_key_1"
    assert rows[0]["tombstone_outcome"] == "ineffective"
    assert rows[0]["tombstone_causes"] == "partitioner_changed"
    assert rows[0]["key_bytes_equal"] == "true"
    assert rows[0]["compacted_old_value_survives"] == "true"


def test_markdown_report_sections(ref_drivers):
    report = check_migration(ref_config(), ref_drivers)
    md = render_markdown({"tool": {"name": "keywake", "version": __version__}, **report})
    assert md.startswith("# keywake migration report: `ref-demo`")
    assert "**Verdict: HAZARD**" in md
    assert "| Logical key | Old bytes | New bytes |" in md
    assert "| `my_key_1` | `6d795f6b65795f31` | `6d795f6b65795f31` | yes | 0 | 2 | ineffective |" in md
    assert "## Minimized failing fixture" in md
    assert "## Drivers" in md
    assert "| Tombstone ineffective (stranded old value) | 1 |" in md


def test_render_report_rejects_unknown_format(ref_drivers):
    report = check_migration(ref_config(), ref_drivers)
    with pytest.raises(ValueError):
        render_report(report, "xml")


def test_cli_encode_utf8_and_fixed_int(capsys):
    assert main(["encode", "--encoding", "utf8", "--value", "customer-42"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out == {
        "encoding": "utf8",
        "keyless": False,
        "hex": "637573746f6d65722d3432",
        "length": 11,
    }
    assert main(["encode", "--encoding", "int32_be", "--value", "42"]) == 0
    assert json.loads(capsys.readouterr().out)["hex"] == "0000002a"
    assert main(["encode", "--encoding", "null", "--value-json", "null"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["keyless"] is True and out["hex"] is None and out["length"] is None


def test_cli_encode_avro_with_schema_file(tmp_path, capsys):
    schemas = tmp_path / "schemas.json"
    schemas.write_text(json.dumps({"1001": "string"}), encoding="utf-8")
    code = main(
        [
            "encode",
            "--encoding",
            "avro",
            "--schema-id",
            "1001",
            "--value-json",
            '"customer-42"',
            "--schemas",
            str(schemas),
        ]
    )
    assert code == 0
    out = json.loads(capsys.readouterr().out)
    assert out["hex"] == "00000003e916637573746f6d65722d3432"
    assert out["length"] == 17


@pytest.mark.parametrize(
    "argv",
    [
        ["encode", "--encoding", "avro", "--value-json", '"x"'],
        ["encode", "--encoding", "utf8"],
        ["encode", "--encoding", "bytes", "--value", "zz"],
        ["hash", "--impl", "not.a.real.impl", "--empty"],
        ["hash", "--impl", "ref.murmur2", "--key-hex", "abc"],
        ["partition", "--impl", "ref.murmur2", "--partitions", "0", "--empty"],
        ["check", "/nonexistent/migration.json"],
    ],
)
def test_cli_errors_return_exit_code_2(argv, capsys):
    assert main(argv) == 2
    assert "keywake:" in capsys.readouterr().err


def test_cli_hash_and_partition_with_ref_impls(capsys):
    assert main(["hash", "--impl", "ref.murmur2", "--key-hex", "6d795f6b65795f31"]) == 0
    assert capsys.readouterr().out.strip() == "1322862588"
    assert main(["hash", "--impl", "ref.murmur2", "--null"]) == 0
    assert capsys.readouterr().out.strip() == "indeterminate"
    assert main(["partition", "--impl", "ref.crc32_consistent", "--partitions", "6", "--key-hex", "6d795f6b65795f31", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "impl": "ref.crc32_consistent",
        "partitions": 6,
        "partition": 2,
    }
    assert main(["partition", "--impl", "ref.crc32_consistent_random", "--partitions", "6", "--empty"]) == 0
    assert capsys.readouterr().out.strip() == "indeterminate"


def test_cli_check_exit_codes_and_output_file(tmp_path, capsys):
    cfg_path = tmp_path / "migration.json"
    cfg_path.write_text(json.dumps(ref_config().to_dict(include_expected=False)), encoding="utf-8")
    out_path = tmp_path / "report.json"
    assert main(["check", str(cfg_path), "--format", "json", "--output", str(out_path), "--quiet"]) == 1
    assert capsys.readouterr().out == ""
    report = json.loads(out_path.read_text(encoding="utf-8"))
    assert report["verdict"] == "hazard"
    assert report["tool"] == {"name": "keywake", "version": __version__}

    pass_path = tmp_path / "pass.json"
    pass_path.write_text(
        json.dumps(ref_config(new_partitioner="ref.murmur2").to_dict(include_expected=False)),
        encoding="utf-8",
    )
    assert main(["check", str(pass_path), "--format", "csv"]) == 0
    csv_text = capsys.readouterr().out
    assert csv_text.startswith("id,value_preview,old_key_hex")

    # --no-minimize leaves out the minimized section
    assert main(["check", str(cfg_path), "--format", "json", "--no-minimize", "--output", str(out_path), "--quiet"]) == 1
    assert "minimized" not in json.loads(out_path.read_text(encoding="utf-8"))

    # unknown format is an argparse error (SystemExit 2)
    with pytest.raises(SystemExit) as excinfo:
        main(["check", str(cfg_path), "--format", "xml"])
    assert excinfo.value.code == 2


def test_cli_drivers_json_lists_registry(capsys):
    assert main(["drivers", "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert "java.default" in data["partitioners"]
    assert "librdkafka.consistent_random" in data["partitioners"]
    assert set(data["backends"]) == {"java", "node", "native", "python_kafka", "ref"}
    assert data["backends"]["ref"]["available"] is True


def test_runtime_env_override_does_not_break_ref_drivers(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("KEYWAKE_RUNTIME", str(tmp_path / "nowhere"))
    assert main(["hash", "--impl", "ref.murmur2", "--empty"]) == 0
    assert capsys.readouterr().out.strip() == "275646681"
    assert main(["--runtime", str(tmp_path / "also-nowhere"), "drivers"]) == 0
    text = capsys.readouterr().out
    assert "missing" in text.lower() or "MISSING" in text
    assert os.environ["KEYWAKE_RUNTIME"] == str((tmp_path / "also-nowhere").resolve())
