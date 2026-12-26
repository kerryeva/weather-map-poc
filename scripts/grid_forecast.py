# SPDX-License-Identifier: GPL-2.0-only
"""仅从本地 OM 读取字段单位。数值复用 extract.py 已写出的原生文件。"""

import json
import subprocess
import sys
from pathlib import Path

from omfiles import OmFileReader

from grid_pack import pack


def forecast(job):
    domain = job["domain"]
    native = Path(job["native"])
    grid = json.loads(subprocess.check_output([
        "node", "--input-type=module", "-e",
        "import {GRID} from './src/catalog.mjs';"
        "import {GFS013_GRID} from './src/regrid.mjs';"
        "console.log(JSON.stringify(process.argv[1]==='ncep_gfs013'?GFS013_GRID:GRID))",
        domain,
    ], cwd=Path(__file__).resolve().parents[1], timeout=5))
    job["grids"] = {domain: grid}
    job["fields"] = {}
    with OmFileReader(job["om"]) as root:
        for name in job["names"]:
            unit = root.get_child_by_name(name).get_child_by_name("unit").read_scalar()
            if not unit:
                raise ValueError(f"{name} 缺少单位")
            job["fields"][name] = dict(
                path=str(native / (name + ".f32")), domain=domain, unit=unit,
                hours=3 if name == "precipitation" else None,
            )
    return pack(job)


if __name__ == "__main__":
    print(json.dumps(forecast(json.load(sys.stdin))))
