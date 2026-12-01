# SPDX-License-Identifier: Apache-2.0
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import traceback

import lancedb
import pyarrow as pa

ROWS = [{"id": 42, "text": "Windows SMB"}]


async def exercise(sdk, stage, uri, name):
    if sdk == "sync":
        db = lancedb.connect(uri)
        if stage == "connect":
            return
        if stage == "write":
            assert name not in db.table_names()
            db.create_table(name, pa.Table.from_pylist(ROWS))
            return
        assert name in db.table_names()
        table = db.open_table(name)
        if stage == "table_apis":
            assert table.to_lance().count_rows() == len(ROWS)
            table.create_fts_index("text")
            hits = table.search("Windows", query_type="fts").to_list()
            assert [row["id"] for row in hits] == [42]
            return
        assert table.to_arrow().to_pylist() == ROWS
    else:
        db = await lancedb.connect_async(uri)
        if stage == "connect":
            return
        if stage == "write":
            assert name not in await db.table_names()
            await db.create_table(name, pa.Table.from_pylist(ROWS))
            return
        assert name in await db.table_names()
        table = await db.open_table(name)
        assert (await table.to_arrow()).to_pylist() == ROWS


def child(sdk, stage, uri, name, cwd, as_path):
    print(f"{sdk} {stage} {uri!r}", flush=True)
    subprocess.run(
        [sys.executable, __file__, sdk, stage, str(uri), name, str(as_path)],
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=True,
        timeout=60,
    )


def run_check(result, stage, check):
    try:
        check()
    except subprocess.CalledProcessError as error:
        result[stage] = error.stdout or str(error)
    except Exception:
        result[stage] = traceback.format_exc()
    else:
        result[stage] = "pass"


def require(condition, detail):
    if not condition:
        raise AssertionError(detail)


def uri_for(form, path):
    if form in {"file-uri", "escaped-file-uri", "local-file-uri"}:
        return path.as_uri()
    if form == "legacy-file-uri":
        return f"file://{path.as_posix()}"
    if form == "legacy-backslash-uri":
        return f"file://{path}"
    if form == "raw-forward":
        return path.as_posix()
    if form == "local-short-file-uri":
        return path.as_uri().replace("file:///", "file:/", 1)
    if form == "legacy-root-relative-uri":
        return f"file:///{path.relative_to(path.anchor).as_posix()}"
    return str(path)


def check_placement(target, cwd):
    require(target.is_dir(), f"missing expected directory: {target}")
    require(not list(cwd.iterdir()), f"unexpected CWD contents: {list(cwd.iterdir())}")


def check_manifest(target, name):
    versions = target / f"{name}.lance" / "_versions"
    require(list(versions.glob("*.manifest")), f"no manifest at {versions}")


def main():
    share = Path(os.environ["UNC_SHARE"])
    physical = Path(os.environ["UNC_PHYSICAL"])
    sdk_sha = os.environ["SDK_SHA"]
    print(
        f"SDK {lancedb.__version__} at {lancedb.__file__}, source {sdk_sha}", flush=True
    )
    results = []
    drive_root = Path(tempfile.gettempdir()).anchor
    with (
        tempfile.TemporaryDirectory(prefix="lancedb-2623-") as temp,
        tempfile.TemporaryDirectory(
            prefix="lancedb-2623-", dir=drive_root
        ) as drive_temp,
    ):
        temp = Path(temp)
        drive_temp = Path(drive_temp)
        hard_link_source = share / "hard-link-source"
        hard_link_source.write_text("smb hard-link probe")
        hard_link = share / "hard-link-target"
        try:
            os.link(hard_link_source, hard_link)
            require(
                hard_link.read_text() == "smb hard-link probe", "hard-link contents"
            )
        except OSError as error:
            print(f"SMB hard-link probe failed: {error}", flush=True)
        else:
            print("SMB hard-link probe passed", flush=True)

        forms = [
            ("raw-backslash", share, physical, False),
            ("raw-forward", share, physical, False),
            ("pathlib", share, physical, False),
            ("legacy-file-uri", share, physical, False),
            ("legacy-backslash-uri", share, physical, False),
            ("file-uri", share, physical, False),
            ("escaped-file-uri", share, physical, False),
            ("raw-backslash", share, physical, True),
            ("file-uri", share, physical, True),
            ("local-path", temp, temp, False),
            ("local-file-uri", temp, temp, False),
            ("local-short-file-uri", temp, temp, False),
            ("legacy-root-relative-uri", drive_temp, drive_temp, False),
        ]
        if os.environ.get("UNC_MAPPED"):
            forms.append(
                ("mapped-drive", Path(os.environ["UNC_MAPPED"]), physical, False)
            )

        seed = share / "seed"
        seed_cwd = temp / "seed-work"
        seed_cwd.mkdir()
        seed_result = {"case": "seed"}
        results.append(seed_result)
        run_check(
            seed_result,
            "write",
            lambda: child("sync", "write", seed, "seed", seed_cwd, True),
        )
        run_check(
            seed_result, "manifest", lambda: check_manifest(physical / "seed", "seed")
        )
        drive_seed = drive_temp / "seed"
        run_check(
            seed_result,
            "drive_seed_write",
            lambda: child("sync", "write", drive_seed, "seed", seed_cwd, True),
        )
        run_check(
            seed_result,
            "drive_seed_manifest",
            lambda: check_manifest(drive_seed, "seed"),
        )
        for index, (form, base, disk, root) in enumerate(forms):
            for sdk in ("sync",) if form.startswith("legacy-") else ("sync", "async"):
                identifier = f"{sdk}_{index}"
                cwd = temp / f"work_{identifier}"
                cwd.mkdir()
                suffix = (
                    f"db space %23 # {identifier}"
                    if form == "escaped-file-uri"
                    else f"db_{identifier}"
                )
                nested = Path("fresh") / suffix
                path, target = (base, disk) if root else (base / nested, disk / nested)
                uri = uri_for(form, path)
                as_path = form == "pathlib"
                name = f"table_{identifier}"
                result = {"case": form, "sdk": sdk, "root": root, "uri": uri}
                results.append(result)
                run_check(
                    result,
                    "connect",
                    lambda: child(sdk, "connect", uri, name, cwd, as_path),
                )
                run_check(result, "placement", lambda: check_placement(target, cwd))
                run_check(
                    result,
                    "write",
                    lambda: child(sdk, "write", uri, name, cwd, as_path),
                )
                run_check(result, "manifest", lambda: check_manifest(target, name))
                run_check(
                    result,
                    "reopen",
                    lambda: child(sdk, "read", uri, name, cwd, as_path),
                )
                if sdk == "sync" and base == share and not root:
                    run_check(
                        result,
                        "table_apis",
                        lambda: child(sdk, "table_apis", uri, name, cwd, as_path),
                    )
                if not root and base == share:
                    seed_uri = uri_for(form, seed)
                    run_check(
                        result,
                        "cross_form_reopen",
                        lambda: child(sdk, "read", seed_uri, "seed", cwd, as_path),
                    )
                if base == drive_temp:
                    run_check(
                        result,
                        "cross_form_reopen",
                        lambda: child(
                            sdk, "read", uri_for(form, drive_seed), "seed", cwd, as_path
                        ),
                    )

    Path(os.environ["UNC_RESULTS"]).write_text(
        json.dumps(results, indent=2), encoding="utf-8"
    )
    for result in results:
        print(json.dumps(result), flush=True)
    metadata = {"case", "sdk", "root", "uri"}
    return int(
        any(
            value != "pass"
            for row in results
            for key, value in row.items()
            if key not in metadata
        )
    )


if __name__ == "__main__":
    if len(sys.argv) > 1:
        sdk, stage, uri, name, as_path = sys.argv[1:]
        asyncio.run(exercise(sdk, stage, Path(uri) if as_path == "True" else uri, name))
    else:
        sys.exit(main())
