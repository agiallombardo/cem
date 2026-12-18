#!/bin/sh
# Writes cem-worker.zip and cem-scheduler.zip, the two continuous WebJobs, to the directory given
# (default: dist/webjobs in the repository), for upload to the App Service.
set -eu
here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
out=${1:-"$here/../../dist/webjobs"}
mkdir -p "$out"
exec python3 - "$here" "$out" <<'PY'
import sys
import zipfile
from pathlib import Path

here, out = map(Path, sys.argv[1:])
for job in ("cem-worker", "cem-scheduler"):
    target = out / f"{job}.zip"
    with zipfile.ZipFile(target, "w") as archive:
        for name, mode in (("run.sh", 0o755), ("settings.job", 0o644)):
            info = zipfile.ZipInfo(name)
            info.external_attr = (0o100000 | mode) << 16
            archive.writestr(info, (here / job / name).read_bytes())
    print(target)
PY
