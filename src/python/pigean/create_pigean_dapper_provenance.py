#!/usr/bin/env python3
# Arguments:
#   --s3-listing-dir DIR       Optional; defaults to data/pigean/s3.
#   --out-provenance-dir DIR   Required; writes one YAML file per result.
#   --in-database FILE        Required unless --skip-database is specified.
#   --skip-database           Generate YAML without inserting database rows.
#   --dapper-linter FILE      Optional; defaults to the local DAPPER linter.
#   --dapper-identity FILE    Optional; defaults to the local DAPPER identity script.
#   --max-results N           Optional; process only the first N results.
#   --lint-all                Optional; lint all documents instead of three samples.
#   --batch-size N            Optional; mint N documents per batch (default 500).
"""Create DAPPER 0.2.0 Pigean provenance from local S3 listing snapshots.

One YAML document is made for each supported result object in
data/pigean/s3/dig-pigean-results.txt. No S3 calls are made. The Scala
stages and Python resources in broadinstitute/dig-aggregator-methods establish
the inferred lineage; listing snapshots establish only observed locations.

Example:
    python3 src/python/pigean/create_pigean_dapper_provenance.py \\
        --in-database data/database/20261109pigeanStartLoad.sqlite \\
        --out-provenance-dir /path/to/PigeanYaml

Use --max-results 3 with a copy of the database for a small integration test.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shlex
import sqlite3
import sys
from collections import Counter
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT / "src" / "python" / "onestep"))
from create_bottom_line_dapper_provenance import lint_documents, mint_documents  # noqa: E402

PIPELINE_TYPE = "pigean"
ANCESTRY_ID = "Unspecified"
LISTING_DIR = REPO_ROOT / "data" / "pigean" / "s3"
LINTER = Path("/Users/mduby/Code/DccWorkspace/DapperSchema/schema/lint/lint_provenance.py")
IDENTITY = Path("/Users/mduby/Code/DccWorkspace/DapperSchema/schema/identity/dapper_identity.py")
METHODS = "https://github.com/broadinstitute/dig-aggregator-methods"
RESULT_TYPES = {
    "gene_stats": "translatePigean.py",
    "gene_set_stats": "translatePigean.py",
    "gene_gene_set_stats": "translatePigean.py",
    "factor": "translateFactor.py",
    "gene_factor": "translateFactor.py",
    "gene_set_factor": "translateFactor.py",
    "combined_gene_stats": "combinePigeanFactor.py",
    "combined_gene_set_stats": "combinePigeanFactor.py",
}
EXPECTED_LISTING_PREFIXES = (
    "s3://dig-pigean-paper-regression-2/out/falcon/inputs/",
    "s3://dig-analysis-data/out/metaanalysis/bottom-line/trans-ethnic/",
)


def normalize_listing_uri(uri: str) -> str:
    """Undo the repeated query prefix in these full-path listing snapshots."""
    if not uri.startswith("s3://"):
        raise ValueError("not an S3 URI")
    bucket, _, key = uri[5:].partition("/")
    if not bucket or not key:
        raise ValueError("S3 URI is missing a bucket or key")
    parts = key.strip("/").split("/")
    for size in range(len(parts) // 2, 0, -1):
        if parts[:size] == parts[size:2 * size]:
            parts = parts[size:]
            break
    return f"s3://{bucket}/{'/'.join(parts)}" + ("/" if uri.endswith("/") else "")


def read_locations(listing_dir: Path) -> dict[str, set[str]]:
    required = (
        "dig-pigean-results.txt",
        "dig-anal-data-out-meta-bl-ethnic.txt",
    )
    optional = (
        "dig-pigean-json-results.txt",
        "dig-anal-data-out-pigean-inputs.txt",
        "dig-anal-data-out-pigean-staging.txt",
        "dig-anal-cfde-out-pigean-staging.txt",
        "dig-anal-data-out-pigean-genelists.txt",
        "dig-anal-data-variants-raw.txt",
        "dig-anal-data-gene_assoc.txt",
        "dig-anal-bin-gwas.txt",
        "dig-anal-bin-hpo.txt",
        "dig-anal-bin-orphanet.txt",
        "dig-anal-bin-pigean-methods.txt",
    )
    missing = [name for name in required if not (listing_dir / name).is_file()]
    if missing:
        raise FileNotFoundError("Missing required S3 listing snapshot(s): " + ", ".join(missing))
    locations = {
        name: {normalize_listing_uri(line.strip()) for line in (listing_dir / name).read_text(encoding="utf-8").splitlines() if line.strip()}
        for name in required + tuple(name for name in optional if (listing_dir / name).is_file())
    }
    locations["_all"] = set().union(*locations.values())
    locations["_dirs"] = set()
    for uri in locations["dig-pigean-results.txt"]:
        parent = uri.rsplit("/", 1)[0] + "/"
        while "/out/falcon/staging/" in parent:
            locations["_dirs"].add(parent)
            parent = parent.rstrip("/").rsplit("/", 1)[0] + "/"
    locations["_bundles"] = {
        uri for uri in locations["dig-pigean-results.txt"]
        if "/staging/falcon/" in uri and "/bundle/" in uri
        and uri.endswith(".huge_statistics.tar.gz")
    }
    locations["_bundle_by_run"] = {}
    for uri in locations["_bundles"]:
        locations["_bundle_by_run"].setdefault(uri.rsplit("/", 1)[0] + "/", []).append(uri)
    return locations


def result_parts(uri: str) -> tuple[str, str, str, str]:
    marker = "/out/pigean/"
    if marker not in uri:
        raise ValueError("result path does not contain out/pigean")
    parts = uri.split(marker, 1)[1].split("/")
    if len(parts) != 5 or parts[0] not in RESULT_TYPES or parts[-1] != parts[0] + ".json":
        raise ValueError("no supported Pigean result producer for this path")
    kind, model, group, phenotype, _ = parts
    if not all((kind, model, group, phenotype)):
        raise ValueError("result path is missing a model, trait group, or phenotype")
    return kind, model, group, phenotype


def node_id(kind: str, value: str) -> str:
    return kind + ":" + hashlib.sha256(value.encode("utf-8")).hexdigest()[:32]


def provenance_filename(uri: str, ancestry: str, case_collisions: set[str]) -> str:
    kind, model, group, phenotype = result_parts(uri)
    stem = f"pigean_{kind}_{model}_{group}_{ancestry}_{phenotype}"
    if stem.casefold() in case_collisions:
        # APFS is commonly case insensitive. Distinguish trait codes whose
        # only difference is letter case without adding a generated number.
        phenotype = "".join("^" + ch if ch.isupper() else ch for ch in phenotype)
        stem = f"pigean_{kind}_{model}_{group}_{ancestry}_{phenotype}"
    filename = stem + ".yaml"
    if len(filename.encode("utf-8")) > 255 or "/" in filename or "\\" in filename:
        raise ValueError("trait code cannot be represented safely in a filename")
    return filename


def case_collision_keys(result_paths: list[str], ancestry: str) -> set[str]:
    names: Counter[str] = Counter()
    for uri in result_paths:
        try:
            kind, model, group, phenotype = result_parts(uri)
        except ValueError:
            continue
        names[f"pigean_{kind}_{model}_{group}_{ancestry}_{phenotype}".casefold()] += 1
    return {name for name, count in names.items() if count > 1}


def script_url(script: str) -> str:
    return f"{METHODS}/blob/master/pigean/src/main/resources/{script}"


def stage_command(script: str, trait_type: str, group: str, phenotype: str, model: str) -> str:
    """Reconstruct the stage invocation from its Scala Job.Script arguments."""
    if script.endswith(".py"):
        command = ["python3", script]
    elif script.endswith(".sh"):
        command = ["bash", script]
    else:
        raise ValueError(f"unsupported activity script type: {script}")

    if script == "runPigean.py":
        command.extend((f"--trait-type={trait_type}", f"--trait-group={group}",
                        f"--phenotype={phenotype}", f"--model={model}"))
    elif script == "makeSumstats.py":
        command.append(f"--phenotype={phenotype}")
    elif script == "factorBetas.py":
        command.extend((f"--trait-group={group}", f"--phenotype={phenotype}",
                        f"--gene-set-size={model}"))
    elif script in {"translatePigean.py", "translateFactor.py", "combinePigeanFactor.py"}:
        command.extend((f"--trait-group={group}", f"--phenotype={phenotype}",
                        f"--model={model}"))
    elif script not in {"gcatIntake.py", "orphanetIntake.py"} and not script.endswith(".sh"):
        raise ValueError(f"no command mapping for activity script: {script}")
    return shlex.join(command)


def falcon_result_parts(uri: str) -> tuple[str, str, str, str, str]:
    """Return stage, model, trait group, trait code, and path within the run."""
    marker = "/out/falcon/staging/"
    if not uri.startswith("s3://dig-pigean-paper-regression-2/") or marker not in uri:
        raise ValueError("result is outside the listed Falcon staging bucket")
    parts = uri.split(marker, 1)[1].split("/")
    stage = parts[0]
    if stage == "combined" and len(parts) == 2 and parts[1] in {
        "gs_mouse_msigdb.tsv", "gss_mouse_msigdb.tsv"
    }:
        return stage, "mouse_msigdb", "all", "all", parts[1]
    if stage == "non-filter-phewas":
        raise ValueError("no matching producer for non-filter-phewas in the Falcon pipeline source")
    if stage == "falcon" and len(parts) >= 4:
        return stage, "none", parts[1], parts[2], "/".join(parts[3:])
    if stage in {"pigean", "eaggl", "phewas"} and len(parts) >= 5:
        return stage, parts[3], parts[1], parts[2], "/".join(parts[4:])
    raise ValueError(f"unsupported Falcon result path: {uri}")


def falcon_filename(uri: str) -> str:
    stage, model, group, phenotype, relative_file = falcon_result_parts(uri)
    # A few Falcon paths repeat the long phenotype in nested filenames.
    relative_name = relative_file.replace(phenotype, "@") if phenotype != "all" else relative_file
    relative_name = relative_name.replace("/", "~")
    filename = f"pigean_{stage}_{model}_{group}_{phenotype}_{ANCESTRY_ID}_{relative_name}.yaml"
    if len(filename.encode("utf-8")) > 255 or any(ch in filename for ch in ("/", "\\")):
        raise ValueError("result path cannot be represented safely in a filename")
    return filename


def falcon_command(script: str, group: str, phenotype: str, model: str) -> str:
    flags = {
        "makeSumstats.py": [f"--phenotype={phenotype}"],
        "falcon.py": ["--trait-type=sumstats", f"--trait-group={group}", f"--phenotype={phenotype}"],
        "runPigean.py": [f"--trait-group={group}", f"--phenotype={phenotype}", f"--model={model}"],
        "runEaggl.py": [f"--trait-group={group}", f"--phenotype={phenotype}", f"--model={model}"],
        "runPhewas.py": [f"--trait-group={group}", f"--phenotype={phenotype}", f"--model={model}"],
        "combineGS.py": [f"--model={model}"],
        "combineGSS.py": [f"--model={model}"],
    }
    if script not in flags:
        raise ValueError(f"no Falcon stage command for {script}")
    return shlex.join(["python3", script, *flags[script]])


def build_falcon_document(uri: str, locations: dict[str, set[str]]) -> tuple[dict, str, str]:
    stage_name, model, group, phenotype, relative_file = falcon_result_parts(uri)
    base = "s3://dig-pigean-paper-regression-2/out/falcon"
    doc: dict[str, list[dict]] = {
        "datasets": [], "files": [], "activities": [], "used_edges": [],
        "was_generated_by_edges": [], "has_file_edges": [],
    }
    datasets: dict[str, str] = {}
    activities: set[str] = set()

    def dataset(path: str, name: str) -> str:
        if path not in datasets:
            observed = path in locations["_all"] or path in locations["_dirs"]
            evidence = (
                "Path present in a supplied S3 listing snapshot."
                if observed else "Path inferred from Falcon pipeline source; no matching input listing was supplied."
            )
            doc["datasets"].append({"id": node_id("dataset", path), "name": name,
                                    "resource_type": "dataset", "description": evidence,
                                    "location": path})
            datasets[path] = node_id("dataset", path)
        return datasets[path]

    def activity(output: str, script: str, inputs: list[str]) -> None:
        key = script + "|" + output
        if key in activities:
            return
        activities.add(key)
        activity_id = node_id("activity", key)
        doc["activities"].append({
            "id": activity_id, "name": f"{Path(script).stem} for {group}/{phenotype} ({model})",
            "activity_type": Path(script).stem,
            "description": "Stage and command reconstructed from the DIG Aggregator Methods Falcon source; execution was not independently confirmed.",
            "script_url": f"{METHODS}/blob/master/falcon/src/main/resources/{script}",
            "repo_url": METHODS,
            "command": falcon_command(script, group, phenotype, model),
        })
        doc["was_generated_by_edges"].append({"subject": output, "predicate": "prov:wasGeneratedBy", "object": activity_id})
        for source in dict.fromkeys(inputs):
            doc["used_edges"].append({"subject": activity_id, "predicate": "prov:used", "object": source})

    terminal = dataset(uri, f"Falcon {stage_name} output {relative_file} for {group}/{phenotype}")
    if stage_name == "combined":
        source = dataset(f"{base}/staging/pigean/", "Pigean staging collection")
        script = "combineGS.py" if relative_file.startswith("gs_") else "combineGSS.py"
        activity(terminal, script, [source])
    else:
        bottom_line_path = f"s3://dig-analysis-data/out/metaanalysis/bottom-line/trans-ethnic/{phenotype}/"
        if bottom_line_path not in locations["dig-anal-data-out-meta-bl-ethnic.txt"]:
            raise ValueError(f"missing bottom-line input directory: {bottom_line_path}")
        bottom_line = dataset(bottom_line_path, f"Bottom-line input for {phenotype}")
        sumstats = dataset(f"{base}/inputs/sumstats/{group}/{phenotype}/", "Falcon sumstats input")
        activity(sumstats, "makeSumstats.py", [bottom_line])
        if stage_name == "falcon":
            activity(terminal, "falcon.py", [sumstats])
        else:
            bundle_prefix = f"{base}/staging/falcon/{group}/{phenotype}/bundle/"
            bundles = locations["_bundle_by_run"].get(bundle_prefix, [])
            if len(bundles) != 1:
                raise ValueError(f"expected one Falcon bundle input under {bundle_prefix}; found {len(bundles)}")
            bundle = dataset(bundles[0], "Falcon bundle input")
            activity(bundle, "falcon.py", [sumstats])
            if stage_name == "pigean":
                activity(terminal, "runPigean.py", [bundle])
            else:
                pigean_run = dataset(f"{base}/staging/pigean/{group}/{phenotype}/{model}/", "Pigean staging output")
                activity(pigean_run, "runPigean.py", [bundle])
                if stage_name == "eaggl":
                    activity(terminal, "runEaggl.py", [pigean_run])
                else:
                    gene_clusters_path = f"{base}/staging/eaggl/{group}/{phenotype}/{model}/gene_clusters.out.gz"
                    if gene_clusters_path not in locations["dig-pigean-results.txt"]:
                        raise ValueError(f"missing PHEWAS input file: {gene_clusters_path}")
                    gene_clusters = dataset(gene_clusters_path, "Eaggl gene clusters input")
                    activity(gene_clusters, "runEaggl.py", [pigean_run])
                    gs_path = f"{base}/staging/combined/gs_{model}.tsv"
                    if gs_path not in locations["dig-pigean-results.txt"]:
                        raise ValueError(f"missing PHEWAS input file: {gs_path}")
                    combined_gs = dataset(gs_path, "Combined gene statistics input")
                    activity(terminal, "runPhewas.py", [gene_clusters, combined_gs])

    file_id = node_id("file", uri)
    doc["files"].append({"id": file_id, "name": relative_file.rsplit("/", 1)[-1],
                         "filename": relative_file.rsplit("/", 1)[-1], "location": uri,
                         "description": "Result object path present in the supplied S3 listing; object contents were not inspected."})
    doc["has_file_edges"].append({"subject": terminal, "predicate": "dapper:hasFile", "object": file_id})
    return doc, f"{group}:{phenotype}", f"Falcon {stage_name} {relative_file} for {group}/{phenotype} ({model})"


def build_document(uri: str, locations: dict[str, set[str]]) -> tuple[dict, str, str]:
    kind, model, group, phenotype = result_parts(uri)
    all_locations = locations["_all"]
    doc: dict[str, list[dict]] = {
        "datasets": [], "files": [], "activities": [], "used_edges": [],
        "was_generated_by_edges": [], "has_file_edges": [],
    }
    datasets: dict[str, str] = {}
    activities: set[str] = set()

    def dataset(path: str, name: str) -> str:
        if path not in datasets:
            identifier = node_id("dataset", path)
            observed = path in all_locations or (path.rstrip("/") + "/") in all_locations
            evidence = "Present in a supplied S3 listing snapshot." if observed else "Location inferred from pipeline source code; absent from supplied listing snapshots."
            doc["datasets"].append({
                "id": identifier, "name": name, "resource_type": "dataset",
                "description": evidence, "location": path,
            })
            datasets[path] = identifier
        return datasets[path]

    def stage(output: str, script: str, inputs: list[str]) -> None:
        activity_key = script + "|" + output
        if activity_key in activities:
            return
        activities.add(activity_key)
        activity = node_id("activity", activity_key)
        doc["activities"].append({
            "id": activity, "name": Path(script).stem + f" for {group}/{phenotype} ({model})",
            "activity_type": Path(script).stem,
            "description": "Pipeline stage and command reconstructed from the DIG Aggregator Methods source; this snapshot does not prove a particular execution.",
            "script_url": script_url(script), "repo_url": METHODS,
            "command": stage_command(script, input_type, group, phenotype, model),
        })
        doc["was_generated_by_edges"].append({"subject": output, "predicate": "prov:wasGeneratedBy", "object": activity})
        for source in dict.fromkeys(inputs):
            doc["used_edges"].append({"subject": activity, "predicate": "prov:used", "object": source})

    base = "s3://dig-analysis-cfde/catalog_v2/out/pigean"
    staging_pigean = dataset(f"{base}/staging/pigean/{group}/{phenotype}/{model}/", "Pigean model staging output")
    input_type = {"gcat_trait": "sumstats", "portal": "sumstats", "rare_v2": "gene_lists"}.get(group)
    if input_type is None:
        raise ValueError(f"unsupported trait group {group!r}")
    input_path = f"s3://dig-analysis-data/out/pigean/inputs/{input_type}/{group}/{phenotype}/"
    input_dataset = dataset(input_path, f"Pigean {input_type} input for {group}/{phenotype}")
    stage(staging_pigean, "runPigean.py", [input_dataset])

    if group == "gcat_trait":
        raw = dataset("s3://dig-analysis-bin/gwas_catalog/", "GWAS Catalog input")
        stage(input_dataset, "gcatIntake.py", [raw])
    elif group == "rare_v2":
        raw = dataset("s3://dig-analysis-bin/orphanet/", "Orphanet source")
        stage(input_dataset, "orphanetIntake.py", [raw])
    else:
        raw = dataset(f"s3://dig-analysis-data/out/metaanalysis/bottom-line/trans-ethnic/{phenotype}/", "Bottom-line trans-ethnic result")
        stage(input_dataset, "makeSumstats.py", [raw])

    def translated(source_kind: str) -> str:
        source_path = f"{base}/{source_kind}/{model}/{group}/{phenotype}/"
        output = dataset(source_path, f"Pigean {source_kind} for {group}/{phenotype}")
        if source_kind in {"factor", "gene_factor", "gene_set_factor"}:
            factor_staging = dataset(f"{base}/staging/factor/{group}/{phenotype}/{model}/", "Factor staging output")
            stage(factor_staging, "factorBetas.py", [staging_pigean])
            stage(output, "translateFactor.py", [factor_staging])
        else:
            stage(output, "translatePigean.py", [staging_pigean])
        return output

    final_dir = uri.rsplit("/", 1)[0] + "/"
    final_dataset = dataset(final_dir, f"Pigean {kind} result for {group}/{phenotype} ({model})")
    if kind.startswith("combined_"):
        data_kind = "gene_stats" if kind == "combined_gene_stats" else "gene_set_stats"
        factor_kind = "gene_factor" if kind == "combined_gene_stats" else "gene_set_factor"
        inputs = [translated(data_kind)]
        factor_uri = f"{base}/{factor_kind}/{model}/{group}/{phenotype}/{factor_kind}.json"
        if factor_uri in locations["dig-pigean-json-results.txt"]:
            inputs.append(translated(factor_kind))
        stage(final_dataset, RESULT_TYPES[kind], inputs)
    elif kind in {"factor", "gene_factor", "gene_set_factor"}:
        factor_staging = dataset(f"{base}/staging/factor/{group}/{phenotype}/{model}/", "Factor staging output")
        stage(factor_staging, "factorBetas.py", [staging_pigean])
        stage(final_dataset, RESULT_TYPES[kind], [factor_staging])
    else:
        stage(final_dataset, RESULT_TYPES[kind], [staging_pigean])

    file_id = node_id("file", uri)
    doc["files"].append({"id": file_id, "name": f"{kind}.json", "filename": f"{kind}.json", "location": uri,
                         "description": "JSON result path present in the supplied S3 listing snapshot; object content was not inspected."})
    doc["has_file_edges"].append({"subject": final_dataset, "predicate": "dapper:hasFile", "object": file_id})
    return doc, f"{group}:{phenotype}", f"Pigean {kind} for {group}/{phenotype} ({model})"


def load_batch(connection: sqlite3.Connection, batch: list[tuple[str, dict, str, str]]) -> None:
    traits = sorted({trait for _, _, trait, _ in batch})
    connection.executemany(
        "INSERT INTO prov_trait (legacy_id, kpn_id, name, description) VALUES (?, ?, ?, NULL) ON CONFLICT(legacy_id) DO NOTHING",
        [(trait, trait, trait) for trait in traits],
    )
    connection.executemany(
        "INSERT INTO prov_artifact (id, pipeline_type, provenance, name, trait_legacy_id, ancestry_id, description) VALUES (?, ?, ?, ?, ?, ?, NULL)",
        [(name.removesuffix(".yaml"), PIPELINE_TYPE, json.dumps(doc, separators=(",", ":")), title, trait, "Unspecified")
         for name, doc, trait, title in batch],
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--s3-listing-dir", type=Path, default=LISTING_DIR,
                        help="Directory containing S3 listing snapshots (default: data/pigean/s3).")
    parser.add_argument("--out-provenance-dir", type=Path, required=True,
                        help="Required directory for generated YAML provenance files.")
    parser.add_argument("--in-database", type=Path,
                        help="SQLite database to load; required unless --skip-database is set.")
    parser.add_argument("--skip-database", action="store_true", help="Write YAML without changing a database.")
    parser.add_argument("--dapper-linter", type=Path, default=LINTER,
                        help=f"DAPPER provenance linter (default: {LINTER}).")
    parser.add_argument("--dapper-identity", type=Path, default=IDENTITY,
                        help=f"DAPPER identity script (default: {IDENTITY}).")
    parser.add_argument("--max-results", type=int, help="Process only the first N result paths for testing.")
    parser.add_argument("--lint-all", action="store_true", help="Lint every document; default checks three representative files.")
    parser.add_argument("--batch-size", type=int, default=500,
                        help="Documents per minting batch (default: 500).")
    args = parser.parse_args()
    if not args.skip_database and args.in_database is None:
        parser.error("--in-database is required unless --skip-database is specified")
    if not args.skip_database and not args.in_database.is_file():
        parser.error(f"database file does not exist: {args.in_database}")
    return args


def main() -> int:
    args = parse_args()
    if args.batch_size < 1 or (args.max_results is not None and args.max_results < 1):
        raise ValueError("batch size and max results must be positive")
    locations = read_locations(args.s3_listing_dir)
    result_paths = sorted(locations["dig-pigean-results.txt"])
    if args.max_results is not None:
        result_paths = result_paths[:args.max_results]
    print(f"Read {len(result_paths)} result object paths from local S3 listings", flush=True)
    args.out_provenance_dir.mkdir(parents=True, exist_ok=True)
    skipped: list[tuple[str, str]] = []
    seen_filenames: set[str] = set()
    samples: dict[str, tuple[str, dict]] = {}
    counts: Counter[str] = Counter()
    connection = None if args.skip_database else sqlite3.connect(args.in_database)
    try:
        if connection is not None:
            connection.execute("INSERT INTO prov_ancestry (ancestry_id, name, description) VALUES ('Unspecified', 'Unspecified', 'Pigean result path does not encode ancestry') ON CONFLICT(ancestry_id) DO NOTHING")
            connection.execute("DELETE FROM prov_artifact WHERE pipeline_type = ?", (PIPELINE_TYPE,))
        for start in range(0, len(result_paths), args.batch_size):
            records: list[tuple[str, dict, str, str]] = []
            for uri in result_paths[start:start + args.batch_size]:
                try:
                    filename = falcon_filename(uri)
                    if filename.casefold() in seen_filenames:
                        raise ValueError(f"filename collides with another result: {filename}")
                    document, trait, title = build_falcon_document(uri, locations)
                    records.append((filename, document, trait, title))
                    seen_filenames.add(filename.casefold())
                except ValueError as exc:
                    skipped.append((uri, str(exc)))
            if not records:
                continue
            minted = dict(mint_documents([(name, doc) for name, doc, _, _ in records], args.dapper_identity))
            batch = [(name, minted[name], trait, title) for name, _, trait, title in records]
            if args.lint_all:
                lint_documents([(name, doc) for name, doc, _, _ in batch], args.dapper_linter, True)
            for name, doc, trait, title in batch:
                kind = name.split("_", 2)[1]
                if kind not in samples:
                    samples[kind] = (name, doc)
                (args.out_provenance_dir / name).write_text(yaml.safe_dump(doc, sort_keys=False, allow_unicode=True), encoding="utf-8")
                counts[kind] += 1
            if connection is not None:
                load_batch(connection, batch)
            print(f"Created {sum(counts.values())}/{len(result_paths)} provenance YAML files", flush=True)
        if not args.lint_all:
            selected = list(samples.values())[:3]
            selected_names = {name for name, _ in selected}
            for name, doc, _, _ in batch:
                if len(selected) >= min(3, sum(counts.values())):
                    break
                if name not in selected_names:
                    selected.append((name, doc))
                    selected_names.add(name)
            lint_documents(selected, args.dapper_linter, True)
            print(f"Linted {len(selected)} sample provenance files", flush=True)
        if connection is not None:
            connection.commit()
    except Exception:
        if connection is not None:
            connection.rollback()
        raise
    finally:
        if connection is not None:
            connection.close()
    database_status = (
        "database load skipped" if args.skip_database
        else f"database rows loaded with pipeline_type={PIPELINE_TYPE}"
    )
    print(f"Created {sum(counts.values())} provenance YAML file(s); {database_status}")
    print("Missing directory listings by bucket (upstream paths referenced by code):")
    for prefix in EXPECTED_LISTING_PREFIXES:
        if any(path.startswith(prefix) for path in locations["_all"]):
            continue
        print(f"- {prefix}")
    print(f"Skipped result paths ({len(skipped)}); first 10 shown:")
    for uri, reason in skipped[:10]:
        print(f"- {uri} — {reason}")
    if len(skipped) > 10:
        report = args.out_provenance_dir / "skipped_result_paths.txt"
        report.write_text("\n".join(f"{uri} — {reason}" for uri, reason in skipped) + "\n", encoding="utf-8")
        print(f"Full skipped path list written to {report}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
