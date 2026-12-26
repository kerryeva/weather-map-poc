"""本地 v1 格点打包。预报与分析仓库使用相同文件。"""

import gzip
import json
import shutil
import sys
import tempfile
import time
from hashlib import sha256
from pathlib import Path

import numpy as np


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def regions(grid):
    nx, ny = grid["nx"], grid["ny"]
    xs = grid["lonMin"] + np.arange(nx) * grid["dx"]
    ys = grid["latMin"] + np.arange(ny) * grid["dy"]
    cuts = [0, *ys.searchsorted([-60, 0, 60]).tolist(), ny]
    for x in xs.searchsorted([-120, -30, 60, 150]).tolist():
        for start, end in zip(cuts, cuts[1:]):
            yield x, start, nx // 4, end - start


def verify_field(path, field, original):
    payload = path.read_bytes()
    if len(payload) != field["bytes"] or sha256(payload).hexdigest() != field["sha256"]:
        raise ValueError(f"{path.name} 文件校验失败")
    restored = np.empty_like(original)
    coverage = np.zeros(original.shape, dtype=np.uint8)
    end = 0
    for x, y, width, height, offset, size, digest in field["blocks"]:
        block = payload[offset:offset + size]
        if offset != end or len(block) != size or sha256(block).hexdigest() != digest:
            raise ValueError(f"{path.name} 块偏移或摘要错误")
        end += size
        values = np.frombuffer(gzip.decompress(block), dtype="<f4").reshape(height, width)
        cols = np.arange(x, x + width) % original.shape[1]
        restored[y:y + height, cols] = values
        coverage[y:y + height, cols] += 1
    if len(field["blocks"]) != 16 or end != len(payload) or not np.all(coverage == 1):
        raise ValueError(f"{path.name} 分块未完整覆盖")
    # 比较位模式，保留 NaN 和带符号零。
    if not np.array_equal(restored.view("<u4"), original.view("<u4")):
        raise ValueError(f"{path.name} 还原结果与原场不一致")


def pack_field(folder, name, source, grid):
    path = folder / (name + ".bin")
    raw = Path(source["path"]).read_bytes()
    if len(raw) != grid["ny"] * grid["nx"] * 4:
        raise ValueError(f"{name} 原生字段字节数不符")
    original = np.frombuffer(raw, dtype="<f4").reshape(grid["ny"], grid["nx"])
    payload = bytearray()
    blocks = []
    for x, y, width, height in regions(grid):
        # 最后一列跨日界线，行顺序保持从南到北。
        cols = np.arange(x, x + width) % grid["nx"]
        data = original[y:y + height, cols].tobytes()
        block = gzip.compress(data, compresslevel=6, mtime=0)
        blocks.append([x, y, width, height, len(payload), len(block), sha256(block).hexdigest()])
        payload.extend(block)
    field = dict(file=path.name, domain=source["domain"], unit=source["unit"],
                 hours=source.get("hours"), bytes=len(payload),
                 sha256=sha256(payload).hexdigest(), blocks=blocks)
    path.write_bytes(payload)
    verify_field(path, field, original)
    return field


def pack(job):
    started = time.monotonic()
    model = job["model"]
    previous = job.get("previous")
    if previous:
        folder = Path(previous["folder"])
        index = previous["index"]
        # 两个 GFS 源域之间还会下载和提取文件，合并前复核先写入的成品。
        for field in index["fields"].values():
            path = folder / field["file"]
            if sha256(path.read_bytes()).hexdigest() != field["sha256"]:
                raise ValueError(f"{path.name} 跨源域合并校验失败")
    else:
        prefix = "gfs-anl" if model == "ANL" else model.lower()
        # 模式目录可能正好是制图目录，时效子目录也可能经符号链接指向它。
        base = (Path(job["output"]) / prefix).resolve()
        root = (base / job["cycle"] / f"F{job['lead']:03}").resolve()
        for directory in job["protected"]:
            protected = Path(directory).resolve()
            if (base.is_relative_to(protected) or protected.is_relative_to(base)
                    or root.is_relative_to(protected) or protected.is_relative_to(root)):
                raise ValueError("格点目录与制图工作目录或地图存储目录重叠")
        root.mkdir(parents=True, exist_ok=True)
        folder = Path(tempfile.mkdtemp(dir=root, prefix="local-"))
        index = dict(version=1, model=model, run=job["run"], lead=job["lead"],
                     valid=job["valid"], sources=[], grids={}, encoding="gzip-float32-le",
                     blockKeys=["x", "y", "width", "height", "offset", "bytes", "sha256"],
                     fields={})
    index["grids"].update(job["grids"])
    index["sources"].extend(job["sources"])
    raw_size = sum(Path(row["path"]).stat().st_size for row in job["fields"].values())
    # 用未压缩体积估算上界并为制图留出空间。
    if shutil.disk_usage(folder).free < job["reserve"] + 2 * raw_size:
        raise OSError("格点输出空间不足，保留制图空间")
    for name, source in job["fields"].items():
        if name in index["fields"]:
            raise ValueError(f"重复格点字段 {name}")
        grid = index["grids"][source["domain"]]
        index["fields"][name] = pack_field(folder, name, source, grid)

    seconds = time.monotonic() - started
    if previous:
        seconds += previous["seconds"]
    if not job["final"]:
        return dict(folder=str(folder), index=index, seconds=seconds)

    # 各源域全部回读通过后，才让本时效的索引可见。
    index["revision"] = sha256(encode(index)).hexdigest()
    pending = folder / "index.tmp"
    pending.write_bytes(encode(index))
    if json.loads(pending.read_bytes()) != index:
        raise ValueError("格点索引回读失败")
    pending.replace(folder / "index.json")
    return dict(status="verified", folder=str(folder), revision=index["revision"],
                fields=len(index["fields"]), bytes=sum(f["bytes"] for f in index["fields"].values()),
                seconds=seconds)


if __name__ == "__main__":
    print(json.dumps(pack(json.load(sys.stdin))))
