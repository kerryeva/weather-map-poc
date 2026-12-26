"""两条生产流程共用的索引校验、版本保留规则和本机发布演练。"""

import fcntl
import json
import os
import re
import shutil
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path

from grid_pack import encode, regions

PREFIX = {"IFS": "ifs", "GFS": "gfs", "ANL": "gfs-anl"}
RUN = r"[0-9]{10}-[a-f0-9]{12}"
HASH = r"[a-f0-9]{64}"
OBJECT = re.compile(rf"runs/{RUN}/F[0-9]{{3}}/{HASH}/(?:index\.json|[A-Za-z0-9_]+\.bin)(?:\.uploading)?")
GRACE = 3600
BUDGET = 10_000_000_000


class NeedsGridData(ValueError):
    """地图存在，本地和格点桶均没有可用的完整数据。"""


def location(entry):
    return f"runs/{entry['runId']}/F{entry['lead']:03}/"


def index_key(entry):
    return location(entry) + entry["revision"] + "/index.json"


def field_key(entry, field):
    return location(entry) + field["sha256"] + "/" + field["file"]


def check_index(raw, model, run_id, lead, sources, fields):
    index = json.loads(raw)
    revision = index.pop("revision")
    if sha256(encode(index)).hexdigest() != revision:
        raise ValueError("格点索引摘要不符")
    if not re.fullmatch(RUN, run_id) or lead not in range(0, 97, 3):
        raise ValueError("地图批次或时效无效")
    run = datetime.strptime(run_id[:10], "%Y%m%d%H")
    valid = run + timedelta(hours=lead)
    if (index["version"] != 1 or index["model"] != model or index["lead"] != lead
            or index["encoding"] != "gzip-float32-le"
            or index["run"] != run.isoformat() + "Z" or index["valid"] != valid.isoformat() + "Z"
            or (model == "ANL" and (lead or run.hour % 6))):
        raise ValueError("格点与地图时次不匹配")
    if not sources or index["sources"] != sources or any(
            not (s.get("sha256") or s.get("etag")) for s in sources):
        raise ValueError("格点与地图原资料版本不匹配")
    if not fields or {k: v["domain"] for k, v in index["fields"].items()} != fields:
        raise ValueError("格点字段不完整或来源不符")
    for name, field in index["fields"].items():
        if (not re.fullmatch(r"[A-Za-z0-9_]+", name) or field["file"] != name + ".bin"
                or not re.fullmatch(HASH, field["sha256"])):
            raise ValueError("格点文件名或摘要无效")
        grid = index["grids"][field["domain"]]
        end = 0
        for block, region in zip(field["blocks"], regions(grid), strict=True):
            if (tuple(block[:4]) != region or block[4] != end or block[5] <= 0
                    or not re.fullmatch(HASH, block[6])):
                raise ValueError("格点分块或偏移无效")
            end += block[5]
        if end != field["bytes"]:
            raise ValueError("格点文件长度不符")
    entry = dict(runId=run_id, lead=lead, valid=index["valid"], revision=revision,
                 indexSha256=sha256(raw).hexdigest())
    return entry, index["fields"]


def merge(entries, entry, model, now, history):
    # 历史记录只保存被替换的摘要或批次标记，不能随旧文件一起过期。
    stamp = now.timestamp()
    run_id = entry["runId"]
    cycle = run_id[:10]
    active = [e for e in entries if "expires" not in e]
    retired = [e for e in entries if e.get("expires", 0) > stamp]
    if model == "ANL":
        latest = max([now, *(datetime.fromisoformat(e["valid"]) for e in active)])
        limit = (latest - timedelta(days=7)).strftime("%Y%m%d%H")
        if cycle <= limit:
            raise ValueError("超出分析格点七天窗口")
    if history.get(run_id) == "retired" or entry["revision"] in history.get(run_id, []):
        raise ValueError("旧版本不能覆盖已补发格点")
    current = [entry]
    new_slot = True
    for old in active:
        if (old["runId"], old["lead"]) != (run_id, entry["lead"]):
            current.append(old)
            continue
        new_slot = False
        if old != entry:
            history.setdefault(run_id, []).append(old["revision"])
            retired.append(dict(old, expires=stamp + GRACE))
    if model == "ANL":
        obsolete = {e["runId"] for e in current if e["runId"][:10] <= limit
                    or (e["runId"][:10] == cycle and e["runId"] != run_id)}
    else:
        leads = {}
        for row in current:
            leads.setdefault(row["runId"], set()).add(row["lead"])
        complete = {r for r, hours in leads.items() if hours == set(range(0, 97, 3))}
        latest = max((r[:10] for r in complete), default="")
        if cycle < latest:
            raise ValueError("不能回写已退役预报")
        obsolete = {r for r in leads if r[:10] < latest}
        # 同一起报更换地图指纹时，旧批复查不能淘汰尚在生产的新分片。
        if new_slot and run_id in complete:
            obsolete.update(r for r in leads if r[:10] == cycle and r != run_id)
    retired.extend(dict(e, expires=stamp + GRACE) for e in current if e["runId"] in obsolete)
    current = [e for e in current if e["runId"] not in obsolete]
    for old_id in obsolete:
        history[old_id] = "retired"
    cycles = {e["runId"][:10] for e in current}
    history = {r: past for r, past in history.items() if r[:10] in cycles}
    merged = sorted(current + retired, key=lambda e: (e["runId"], e["lead"], e.get("expires", 0)))
    return merged, history


def read_catalog(previous, model, run_id, lead):
    entries = []
    history = {}
    if previous is not None:
        doc = json.loads(previous)
        if doc["version"] != 1 or doc["model"] != model:
            raise ValueError("发布目录无效")
        entries = doc["entries"]
        history = doc.get("history", {})
        for old in entries:
            if (not re.fullmatch(RUN, old["runId"]) or not re.fullmatch(HASH, old["revision"])
                    or old["lead"] not in range(0, 97, 3)):
                raise ValueError("发布路径无效")
    current = next((e for e in entries if e["runId"] == run_id and e["lead"] == lead
                    and "expires" not in e), None)
    return entries, history, current


def checked_payload(folder, field):
    data = (folder / field["file"]).read_bytes()
    if len(data) != field["bytes"] or sha256(data).hexdigest() != field["sha256"]:
        raise ValueError(f"{field['file']} 文件损坏")
    for *_, start, size, digest in field["blocks"]:
        if sha256(data[start:start + size]).hexdigest() != digest:
            raise ValueError(f"{field['file']} 块摘要不符")
    return data


def write_checked(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    pending = path.with_name(path.name + ".uploading")
    pending.write_bytes(data)
    if pending.read_bytes() != data:
        raise OSError(f"{path.name} 回读校验失败")
    pending.replace(path)


def collect(base, inventory, merged, entry, rows, now):
    # 先回收上次已退役且过了宽限期的版本，给本轮腾出空间。保护本次续传的文件。
    live = {base / index_key(entry)}
    live.update(base / field_key(entry, field) for field in rows.values())
    deferred = set()
    for row in merged:
        if row == entry:
            continue
        path = base / index_key(row)
        # 多份索引同时丢失时，保护各自整个时效，允许逐个补回。
        data = path.read_bytes() if path.exists() else None
        if not data or sha256(data).hexdigest() != row["indexSha256"]:
            deferred.add(base / location(row))
            continue
        live.add(path)
        live.update(base / field_key(row, f) for f in json.loads(data)["fields"].values())
    obsolete = [path for path, stat in inventory.items() if path.is_relative_to(base)
                and OBJECT.fullmatch(path.relative_to(base).as_posix())
                and path.parents[1] not in deferred and path not in live
                and stat.st_mtime <= now.timestamp() - GRACE]
    for path in obsolete:
        path.unlink()
        del inventory[path]
    return len(obsolete), sorted(str(p.relative_to(base)) for p in deferred)


def publish(root, folder, model, run_id, lead, sources, fields, *, protected, reserve,
            now=None, budget=BUDGET):
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    root = Path(root).resolve()
    directories = [*protected, folder] if folder else protected
    for directory in directories:
        path = Path(directory).resolve()
        if root.is_relative_to(path) or path.is_relative_to(root):
            raise ValueError("格点桶与制图或打包目录重叠")
    root.mkdir(parents=True, exist_ok=True)
    # 本机两条流程及并行分片共用一个锁，容量快照、目录合并与清理不交叉。
    lock = os.open(root, os.O_RDONLY)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        base = root / PREFIX[model]
        inventory = {}
        for path in root.rglob("*"):
            if path.is_symlink():
                raise ValueError("格点桶不能含符号链接")
            if path.is_file():
                inventory[path] = path.stat()
        catalog = base / "available.json"
        previous = catalog.read_bytes() if catalog.exists() else None
        entries, history, current = read_catalog(previous, model, run_id, lead)
        if folder:
            raw = (folder / "index.json").read_bytes()
        else:
            # 本机打包目录已清理时，先核实桶中的版本和所有字段，不需要再次解码。
            if not current or not (base / index_key(current)).exists():
                raise NeedsGridData("缺少匹配的格点索引，需用原资料补生成")
            raw = (base / index_key(current)).read_bytes()
            if sha256(raw).hexdigest() != current["indexSha256"]:
                raise NeedsGridData("已发布索引损坏，需用原资料补生成")
        entry, rows = check_index(raw, model, run_id, lead, sources, fields)
        if not folder and entry != current:
            raise ValueError("目录与格点索引不符")
        merged, history = merge(entries, entry, model, now, history)
        body = encode(dict(version=1, model=model, entries=merged, history=history))
        index = base / index_key(entry)
        removed, deferred = collect(base, inventory, merged, entry, rows, now)
        pending = []
        for field in rows.values():
            target = base / field_key(entry, field)
            if target.exists() and sha256(target.read_bytes()).hexdigest() == field["sha256"]:
                continue
            pending.append((target, field))
        if any(not folder or not (folder / f["file"]).exists() for _, f in pending):
            raise NeedsGridData("缺少待补发字段，需用原资料补生成")
        need_index = not index.exists() or index.read_bytes() != raw
        added = sum(f["bytes"] for _, f in pending) + len(raw) * need_index
        added += len(body) if previous != body else 0
        peak = sum(s.st_size for s in inventory.values()) + added
        if peak > budget or shutil.disk_usage(root).free < reserve + added:
            raise OSError("格点合计容量或制图预留空间不足")
        for target, field in pending:
            write_checked(target, checked_payload(folder, field))
        if need_index:
            write_checked(index, raw)
        if previous != body:
            write_checked(catalog, body)
        return dict(status="published", revision=entry["revision"], uploaded=len(pending),
                    peakBytes=peak, removed=removed, cleanupDeferred=deferred)
    finally:
        os.close(lock)
