"""keywake command line interface."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from . import __version__
from .config import load_config
from .keys import ENCODINGS, KeywakeError, encode_key, normalize_schemas
from .librdkafka import DriverUnavailable
from .migration import check_migration
from .partitioners import PARTITIONERS
from .report import render_report
from .runtime import backend_availability
from .vectors import HASH_IMPLS, load_vectors, verify_vectors
from .workers import Drivers


def _key_selector(args: argparse.Namespace) -> bytes | None:
    if getattr(args, "null", False):
        return None
    if getattr(args, "empty", False):
        return b""
    hex_value = getattr(args, "key_hex", None)
    if hex_value is None:
        raise KeywakeError("provide one of --key-hex, --empty or --null")
    try:
        return bytes.fromhex(hex_value)
    except ValueError as exc:
        raise KeywakeError(f"--key-hex is not valid hex: {hex_value!r}") from exc


def _add_key_selector(parser: argparse.ArgumentParser) -> None:
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--key-hex", help="serialized key bytes as hex")
    group.add_argument("--empty", action="store_true", help="zero-length non-null key (b'')")
    group.add_argument("--null", action="store_true", help="null key (no key)")


def _cmd_encode(args: argparse.Namespace) -> int:
    if args.encoding == "avro":
        if args.schema_id is None:
            raise KeywakeError("--schema-id is required for avro encoding")
        if args.value_json is not None:
            value = json.loads(args.value_json)
        elif args.value is not None:
            value = json.loads(args.value)
        else:
            raise KeywakeError("provide --value or --value-json for avro encoding")
        encoder: dict[str, Any] = {"encoding": "avro", "schema_id": args.schema_id}
    else:
        if args.value_json is not None:
            value = json.loads(args.value_json)
        elif args.value is not None:
            value = args.value
        elif args.encoding in ("empty", "null"):
            value = None
        else:
            raise KeywakeError(f"--value is required for {args.encoding} encoding")
        encoder = {"encoding": args.encoding}

    schemas = None
    if args.schemas:
        try:
            raw_schemas = json.loads(Path(args.schemas).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise KeywakeError(f"cannot load --schemas {args.schemas}: {exc}") from exc
        schemas = normalize_schemas(raw_schemas)
    encoded = encode_key(encoder, value, schemas)
    out = {
        "encoding": args.encoding,
        "keyless": encoded is None,
        "hex": None if encoded is None else encoded.hex(),
        "length": None if encoded is None else len(encoded),
    }
    print(json.dumps(out, ensure_ascii=False))
    return 0


def _cmd_hash(args: argparse.Namespace) -> int:
    if args.impl not in HASH_IMPLS:
        raise KeywakeError(f"hash supports: {', '.join(HASH_IMPLS)}")
    key = _key_selector(args)
    with Drivers() as drivers:
        result = drivers.hash(args.impl, key)
    if args.json:
        print(json.dumps({"impl": args.impl, "hash": result}))
    else:
        print("indeterminate" if result is None else str(result))
    return 0


def _cmd_partition(args: argparse.Namespace) -> int:
    key = _key_selector(args)
    with Drivers() as drivers:
        result = drivers.partition(args.impl, args.partitions, key)
    if args.json:
        print(json.dumps({"impl": args.impl, "partitions": args.partitions, "partition": result}))
    else:
        print("indeterminate" if result is None else str(result))
    return 0


def _cmd_check(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    with Drivers() as drivers:
        report = check_migration(cfg, drivers, minimize=not args.no_minimize)
    full_report: dict[str, Any] = {
        "tool": {"name": "keywake", "version": __version__},
        **report,
    }
    rendered = render_report(full_report, args.format)
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered, encoding="utf-8")
    if not args.quiet:
        sys.stdout.write(rendered)
    return 0 if report["verdict"] == "pass" else 1


def _cmd_verify_vectors(args: argparse.Namespace) -> int:
    data = load_vectors(args.vectors)
    with Drivers() as drivers:
        result = verify_vectors(data, drivers)
    if args.json:
        print(json.dumps(result, indent=2, ensure_ascii=False))
    else:
        status = "PASS" if result["ok"] else "FAIL"
        print(
            f"{status}: {result['checks']} checks across {result['confluent_rows']} Confluent table "
            f"rows and {result['recorded_vectors']} recorded vectors"
        )
        for failure in result["failures"][:20]:
            print(
                f"  FAIL {failure['context']}: expected {failure['expected']!r}, "
                f"got {failure['actual']!r}"
            )
        if len(result["failures"]) > 20:
            print(f"  ... and {len(result['failures']) - 20} more")
    return 0 if result["ok"] else 1


def _cmd_drivers(args: argparse.Namespace) -> int:
    availability = backend_availability()
    if args.json:
        print(
            json.dumps(
                {"partitioners": {k: vars(v) for k, v in PARTITIONERS.items()}, "backends": availability},
                indent=2,
            )
        )
        return 0
    print(f"keywake {__version__}")
    print("Backends:")
    for name, state in availability.items():
        print(f"  {name:<12} {'available' if state['available'] else 'MISSING':<10} {state['detail']}")
    print("Partitioners:")
    for name, info in PARTITIONERS.items():
        state = availability[info.backend]
        mark = "ok" if state["available"] else "missing-runtime"
        print(f"  {name:<32} {mark:<15} {info.label}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="keywake",
        description=(
            "Offline Kafka producer-migration checker: serialized key bytes, partition routing "
            "and compacted tombstone outcomes across pinned real client partitioners."
        ),
    )
    parser.add_argument("--version", action="version", version=f"keywake {__version__}")
    parser.add_argument(
        "--runtime",
        help="path to the pinned driver runtime (default: $KEYWAKE_RUNTIME or <repo>/.runtime)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_encode = sub.add_parser("encode", help="encode a logical key to bytes")
    p_encode.add_argument("--encoding", required=True, choices=ENCODINGS)
    p_encode.add_argument("--value", help="logical value (for avro: JSON text)")
    p_encode.add_argument("--value-json", help="logical value as JSON (takes precedence over --value)")
    p_encode.add_argument("--schema-id", type=int, help="local Confluent schema ID (avro only)")
    p_encode.add_argument("--schemas", help="JSON file mapping local schema IDs to Avro schemas")
    p_encode.set_defaults(func=_cmd_encode)

    p_hash = sub.add_parser("hash", help="hash a serialized key with a pinned implementation")
    p_hash.add_argument("--impl", required=True, help=f"one of: {', '.join(HASH_IMPLS)}")
    _add_key_selector(p_hash)
    p_hash.add_argument("--json", action="store_true")
    p_hash.set_defaults(func=_cmd_hash)

    p_part = sub.add_parser("partition", help="route a serialized key with a real partitioner")
    p_part.add_argument("--impl", required=True, choices=sorted(PARTITIONERS))
    p_part.add_argument("--partitions", required=True, type=int)
    _add_key_selector(p_part)
    p_part.add_argument("--json", action="store_true")
    p_part.set_defaults(func=_cmd_partition)

    p_check = sub.add_parser("check", help="evaluate a migration config/fixture")
    p_check.add_argument("config", help="path to a migration JSON config")
    p_check.add_argument(
        "--format", choices=["text", "json", "csv", "markdown"], default="text", help="report format"
    )
    p_check.add_argument("--output", "-o", help="write the rendered report to this file")
    p_check.add_argument("--no-minimize", action="store_true", help="skip key minimization")
    p_check.add_argument("--quiet", action="store_true", help="do not print the report to stdout")
    p_check.set_defaults(func=_cmd_check)

    p_vec = sub.add_parser("verify-vectors", help="check live drivers against reference vectors")
    p_vec.add_argument("vectors", nargs="?", help="vectors JSON (default: fixtures/vectors/reference_vectors.json)")
    p_vec.add_argument("--json", action="store_true")
    p_vec.set_defaults(func=_cmd_verify_vectors)

    p_drv = sub.add_parser("drivers", help="show partitioner registry and pinned runtime availability")
    p_drv.add_argument("--json", action="store_true")
    p_drv.set_defaults(func=_cmd_drivers)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if getattr(args, "runtime", None):
        os.environ["KEYWAKE_RUNTIME"] = str(Path(args.runtime).expanduser().resolve())
    try:
        result: int = args.func(args)
        return result
    except KeywakeError as exc:
        print(f"keywake: error: {exc}", file=sys.stderr)
        return 2
    except DriverUnavailable as exc:
        print(f"keywake: driver unavailable: {exc}", file=sys.stderr)
        return 2
    except ValueError as exc:
        print(f"keywake: error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
