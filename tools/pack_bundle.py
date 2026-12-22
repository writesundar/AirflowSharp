#!/usr/bin/env python3
"""Pack a compiled native C# executable into an Apache Airflow 3.4 AFBNDL01 bundle.

Airflow's built-in ``airflow.sdk.coordinators.executable.ExecutableCoordinator``
expects a single binary file laid out as:

    [native executable bytes]
    [optional embedded source bytes]
    [UTF-8 YAML metadata bytes]
    [64-byte AFBNDL01 footer]

Footer layout (64 bytes):
    bytes  0..12 : <III  (source_len, metadata_len, footer_ver=1)
    bytes 12..44 : 32-byte SHA-256 of the binary region [0, source_start)
    bytes 44..56 : 12 reserved zero bytes
    bytes 56..64 : b"AFBNDL01"
"""

from __future__ import annotations

import argparse
import hashlib
import pathlib
import stat
import struct

FOOTER_MAGIC = b"AFBNDL01"
FOOTER_VERSION = 1


def build_metadata_yaml(
    dag_ids: list[str],
    schema_version: str,
    source_entries: list[dict[str, object]],
    entrypoint_path: str | None,
) -> bytes:
    lines = [
        "sdk:",
        "  language: csharp",
        f'  supervisor_schema_version: "{schema_version}"',
        "dags:",
    ]
    for dag_id in dag_ids:
        lines.append(f"  {dag_id}: {{}}")

    if source_entries and entrypoint_path:
        lines.append(f'entrypoint_path: "{entrypoint_path}"')
        lines.append("sources:")
        for entry in source_entries:
            lines.append(f'  - path: "{entry["path"]}"')
            lines.append(f'    offset: {entry["offset"]}')
            lines.append(f'    length: {entry["length"]}')
            lines.append(f'    sha256: "{entry["sha256"]}"')
        lines.append("dag_source_paths:")
        for dag_id in dag_ids:
            lines.append(f'  {dag_id}: "{entrypoint_path}"')

    lines.append("")
    return "\n".join(lines).encode("utf-8")


def pack_bundle(
    binary_path: pathlib.Path,
    output_path: pathlib.Path,
    dag_ids: list[str],
    schema_version: str,
    source_path: pathlib.Path | None = None,
) -> None:
    binary_bytes = binary_path.read_bytes()
    if not binary_bytes:
        raise ValueError(f"Binary {binary_path} is empty")

    source_bytes = b""
    source_entries: list[dict[str, object]] = []
    entrypoint_name: str | None = None

    if source_path is not None:
        raw_src = source_path.read_bytes()
        entrypoint_name = source_path.name
        source_entries.append(
            {
                "path": entrypoint_name,
                "offset": 0,
                "length": len(raw_src),
                "sha256": hashlib.sha256(raw_src).hexdigest(),
            }
        )
        source_bytes = raw_src

    metadata_bytes = build_metadata_yaml(dag_ids, schema_version, source_entries, entrypoint_name)
    binary_sha256 = hashlib.sha256(binary_bytes).digest()

    footer = (
        struct.pack("<III", len(source_bytes), len(metadata_bytes), FOOTER_VERSION)
        + binary_sha256
        + (b"\x00" * 12)
        + FOOTER_MAGIC
    )
    assert len(footer) == 64

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(binary_bytes + source_bytes + metadata_bytes + footer)

    try:
        mode = output_path.stat().st_mode
        output_path.chmod(mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    except OSError:
        pass

    print(
        f"Packed Airflow executable bundle: {output_path} "
        f"(binary={len(binary_bytes)} B, source={len(source_bytes)} B, "
        f"metadata={len(metadata_bytes)} B, dags={dag_ids})"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Pack a C# native binary into an Airflow AFBNDL01 bundle.")
    parser.add_argument("--binary", required=True, type=pathlib.Path, help="Input compiled executable")
    parser.add_argument("--output", required=True, type=pathlib.Path, help="Output Airflow bundle file")
    parser.add_argument("--dag-id", action="append", required=True, help="DAG ID served by this bundle (repeatable)")
    parser.add_argument("--schema-version", default="2026-12-01", help="Airflow supervisor schema version")
    parser.add_argument("--source", type=pathlib.Path, default=None, help="Optional C# source file to embed for UI Code tab")
    args = parser.parse_args()

    pack_bundle(args.binary, args.output, args.dag_id, args.schema_version, args.source)


if __name__ == "__main__":
    main()
