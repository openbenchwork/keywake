"""Render migration check results as text, JSON, CSV or Markdown."""

from __future__ import annotations

import csv
import io
import json
from typing import Any

from .migration import CAUSE_LABELS

CSV_COLUMNS = [
    "id",
    "value_preview",
    "old_key_hex",
    "new_key_hex",
    "key_bytes_equal",
    "old_partition",
    "new_partition",
    "old_partitions",
    "new_partitions",
    "routing_old",
    "routing_new",
    "tombstone_outcome",
    "tombstone_effective",
    "tombstone_causes",
    "chance_effective",
    "compacted_old_value_survives",
    "update_outcome",
    "update_causes",
    "update_old_value_survives",
    "explanation",
]


def _fmt_partition(partition: int | None) -> str:
    return "indeterminate" if partition is None else str(partition)


def _fmt_yes_no(value: Any) -> str:
    if value is True:
        return "YES"
    if value is False:
        return "NO"
    if value is None:
        return "INDETERMINATE"
    return str(value)


def _fmt_causes(causes: list[str]) -> str:
    if not causes:
        return "-"
    return ", ".join(CAUSE_LABELS.get(c, c) for c in causes)


def _fmt_chance(chance: float | None) -> str:
    if chance is None:
        return "-"
    if chance == 1.0:
        return "1"
    if chance == 0.0:
        return "0"
    return f"{chance:.4g}"


def render_text(report: dict[str, Any]) -> str:
    lines: list[str] = []
    s = report["summary"]
    lines.append(f"Migration            {report['name']}")
    if report.get("description"):
        lines.append(f"Description          {report['description']}")
    lines.append(f"Verdict              {s['verdict'].upper()} ({s['hazards']}/{s['keys']} keys hazardous)")
    lines.append(
        f"Old producer         {report['old']['producer']} | partitioner={report['old']['partitioner']} "
        f"| partitions={report['old']['partitions']} | encoder={report['old']['encoder_description']}"
    )
    lines.append(
        f"New producer         {report['new']['producer']} | partitioner={report['new']['partitioner']} "
        f"| partitions={report['new']['partitions']} | encoder={report['new']['encoder_description']}"
    )
    lines.append(
        "Tombstones           "
        f"effective={s['tombstone_effective']} ineffective={s['tombstone_ineffective']} "
        f"indeterminate={s['tombstone_indeterminate']} n/a={s['tombstone_not_applicable']}"
    )
    lines.append(
        "Updates              "
        f"superseded={s['update_superseded']} stranded={s['update_stranded']} "
        f"indeterminate={s['update_indeterminate']} n/a={s['update_not_applicable']}"
    )
    if s["cause_counts"]:
        causes = ", ".join(
            f"{CAUSE_LABELS.get(c, c)}={n}" for c, n in s["cause_counts"].items()
        )
        lines.append(f"Causes               {causes}")

    for row in report["keys"]:
        lines.append("")
        lines.append(f"Logical key          {row['id']}")
        lines.append(
            f"Old partition        {_fmt_partition(row['old_partition'])} "
            f"({report['old']['partitioner']}, {row['old_partitions']} partitions)"
        )
        lines.append(
            f"New partition        {_fmt_partition(row['new_partition'])} "
            f"({report['new']['partitioner']}, {row['new_partitions']} partitions)"
        )
        old_hex = "(null key)" if row["old_key_hex"] is None else row["old_key_hex"] or "(empty)"
        new_hex = "(null key)" if row["new_key_hex"] is None else row["new_key_hex"] or "(empty)"
        bytes_word = "identical" if row["key_bytes_equal"] else "DIFFERENT"
        lines.append(f"Serialized bytes     {bytes_word} (old={old_hex}, new={new_hex})")
        lines.append(f"Tombstone effective  {row['tombstone_effective'].upper()}")
        lines.append(f"Cause                {_fmt_causes(row['tombstone_causes'])}")
        if row["tombstone_outcome"] == "indeterminate":
            lines.append(f"Chance effective     {_fmt_chance(row['chance_effective'])} (uniform-random assumption)")
        lines.append(
            f"Update outcome       {row['update_outcome'].upper()} "
            f"(old value survives={_fmt_yes_no(row['update_old_value_survives'])})"
        )
        if row["update_causes"] and row["update_causes"] != row["tombstone_causes"]:
            lines.append(f"Update causes        {_fmt_causes(row['update_causes'])}")
        lines.append(f"Explanation          {row['explanation']}")

    minimized = report.get("minimized")
    if minimized and minimized.get("verdict") != "pass":
        ids = ", ".join(k["id"] for k in minimized["keys"])
        lines.append("")
        lines.append(f"Minimized fixture    {len(minimized['keys'])} key(s): {ids}")
    return "\n".join(lines) + "\n"


def render_json(report: dict[str, Any]) -> str:
    return json.dumps(report, indent=2, ensure_ascii=False, sort_keys=False) + "\n"


def render_csv(report: dict[str, Any]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=CSV_COLUMNS, lineterminator="\n")
    writer.writeheader()
    for row in report["keys"]:
        flat: dict[str, Any] = {}
        for col in CSV_COLUMNS:
            value = row.get(col)
            if col in ("tombstone_causes", "update_causes"):
                value = ";".join(value or [])
            elif isinstance(value, bool):
                value = "true" if value else "false"
            elif value is None:
                value = ""
            flat[col] = value
        writer.writerow(flat)
    return buffer.getvalue()


def _md_escape(text: Any) -> str:
    return str(text).replace("|", "\\|").replace("\n", " ")


def _md_hex(value: str | None) -> str:
    if value is None:
        return "`null`"
    if value == "":
        return "`\"\"` (empty)"
    return f"`{value}`"


def render_markdown(report: dict[str, Any]) -> str:
    s = report["summary"]
    out: list[str] = []
    out.append(f"# keywake migration report: `{report['name']}`")
    out.append("")
    if report.get("description"):
        out.append(report["description"])
        out.append("")
    verdict = s["verdict"].upper()
    out.append(f"**Verdict: {verdict}** — {s['hazards']} of {s['keys']} key(s) hazardous.")
    out.append("")
    out.append("| Side | Producer | Partitioner | Partitions | Encoder |")
    out.append("|---|---|---|---|---|")
    for side in ("old", "new"):
        spec = report[side]
        out.append(
            f"| {side} | {_md_escape(spec['producer'])} | `{spec['partitioner']}` | "
            f"{spec['partitions']} | `{spec['encoder_description']}` |"
        )
    out.append("")
    out.append("## Summary")
    out.append("")
    out.append("| Metric | Count |")
    out.append("|---|---:|")
    for label, key in [
        ("Keys evaluated", "keys"),
        ("Hazardous keys", "hazards"),
        ("Serialized key bytes identical", "bytes_identical"),
        ("Serialized key bytes differ", "bytes_differ"),
        ("Tombstone effective", "tombstone_effective"),
        ("Tombstone ineffective (stranded old value)", "tombstone_ineffective"),
        ("Tombstone indeterminate (nondeterministic routing)", "tombstone_indeterminate"),
        ("Tombstone not applicable (old keyless)", "tombstone_not_applicable"),
        ("Update supersedes old value", "update_superseded"),
        ("Update strands old value", "update_stranded"),
        ("Update indeterminate", "update_indeterminate"),
    ]:
        out.append(f"| {label} | {s[key]} |")
    out.append("")
    out.append("## Per-key results")
    out.append("")
    out.append(
        "| Logical key | Old bytes | New bytes | Bytes equal | Old part | New part | "
        "Tombstone | Causes | Update outcome | Chance effective |"
    )
    out.append("|---|---|---|---:|---:|---:|---|---|---|---:|")
    for row in report["keys"]:
        out.append(
            "| `{id}` | {old} | {new} | {eq} | {op} | {np} | {tb} | {causes} | {upd} | {chance} |".format(
                id=_md_escape(row["id"]),
                old=_md_hex(row["old_key_hex"]),
                new=_md_hex(row["new_key_hex"]),
                eq="yes" if row["key_bytes_equal"] else "NO",
                op=_fmt_partition(row["old_partition"]),
                np=_fmt_partition(row["new_partition"]),
                tb=row["tombstone_outcome"],
                causes=_md_escape(_fmt_causes(row["tombstone_causes"])),
                upd=row["update_outcome"],
                chance=_fmt_chance(row["chance_effective"]),
            )
        )
    out.append("")
    out.append("## Explanations")
    out.append("")
    for row in report["keys"]:
        out.append(f"- **`{row['id']}`**: {row['explanation']} Update: {row['update_explanation']}")
    minimized = report.get("minimized")
    if minimized and minimized.get("verdict") != "pass":
        ids = ", ".join(f"`{k['id']}`" for k in minimized["keys"])
        out.append("")
        out.append("## Minimized failing fixture")
        out.append("")
        out.append(f"{len(minimized['keys'])} key(s) still fail: {ids}.")
        out.append("")
        out.append("```json")
        out.append(json.dumps(minimized["config"], indent=2, ensure_ascii=False))
        out.append("```")
    out.append("")
    out.append("## Drivers")
    out.append("")
    out.append("| Impl | Label | Driver |")
    out.append("|---|---|---|")
    for entry in report.get("partitioners", []):
        out.append(
            f"| `{entry['impl']}` | {_md_escape(entry['label'])} | `{json.dumps(entry['driver'], sort_keys=True)}` |"
        )
    return "\n".join(out) + "\n"


def render_report(report: dict[str, Any], fmt: str) -> str:
    if fmt == "text":
        return render_text(report)
    if fmt == "json":
        return render_json(report)
    if fmt == "csv":
        return render_csv(report)
    if fmt == "markdown":
        return render_markdown(report)
    raise ValueError(f"unknown report format {fmt!r}")
