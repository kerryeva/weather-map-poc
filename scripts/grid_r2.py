"""仅在地图发布步骤结束后运行。两仓库持有同一把限时写锁，按时效提交目录。"""

import base64
import json
import os
import random
import re
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import md5, sha256
from uuid import uuid4

from grid_publish import (
    BUDGET, GRACE, OBJECT, PREFIX, NeedsGridData, check_index, checked_payload, encode,
    field_key, index_key, location, merge, read_catalog,
)

BUCKET = "weather-grids"
LEASE = "_grid-publication.json"


def connect():
    import boto3
    from botocore.config import Config

    account = os.environ.pop("GRIDS_R2_ACCOUNT_ID", "")
    key = os.environ.pop("GRIDS_R2_ACCESS_KEY_ID", None)
    secret = os.environ.pop("GRIDS_R2_SECRET_ACCESS_KEY", None)
    if not re.fullmatch("[a-f0-9]{32}", account) or not key or not secret:
        raise ValueError("缺少格点桶专用读写配置")
    return boto3.client("s3", endpoint_url=f"https://{account}.r2.cloudflarestorage.com",
                        aws_access_key_id=key, aws_secret_access_key=secret, region_name="auto",
                        config=Config(connect_timeout=4, read_timeout=12,
                                      retries={"total_max_attempts": 1},
                                      request_checksum_calculation="when_required",
                                      response_checksum_validation="when_required"))


def read(client, key):
    try:
        response = client.get_object(Bucket=BUCKET, Key=key)
    except client.exceptions.NoSuchKey:
        return None, None
    with response["Body"] as stream:
        return stream.read(), response["ETag"]


def write(client, key, data, etag):
    condition = {"IfMatch": etag} if etag else {"IfNoneMatch": "*"}
    digest = base64.b64encode(md5(data).digest()).decode()
    result = client.put_object(Bucket=BUCKET, Key=key, Body=data, ContentMD5=digest,
                               ContentType="application/json" if key.endswith(".json")
                               else "application/octet-stream", **condition)
    return result["ETag"]


@contextmanager
def exclusive(client):
    # 不删除锁对象。每次交接都改变 ETag，迟到的释放操作不能覆盖新持有者。
    from botocore.exceptions import ClientError

    deadline = time.monotonic() + 120
    owner = uuid4().hex
    while True:
        data, tag = read(client, LEASE)
        now = time.time()
        if data is None or json.loads(data)["expires"] <= now:
            expires = now + 180
            try:
                locked = write(client, LEASE, encode(dict(owner=owner, expires=expires)), tag)
                break
            except ClientError as exc:
                if exc.response["ResponseMetadata"]["HTTPStatusCode"] not in (412, 429):
                    raise
        if time.monotonic() >= deadline:
            raise TimeoutError("格点桶仍有其他任务在发布")
        time.sleep(random.uniform(1, 3))

    def check():
        if time.time() >= expires - 30:
            raise TimeoutError("格点发布超出写锁安全时限")

    try:
        yield check
    finally:
        released = encode(dict(owner=owner, expires=0))
        try:
            write(client, LEASE, released, locked)
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 429:
                raise
            # 快速失败时，释放锁可能与上一次写入相隔不到一秒。
            time.sleep(1)
            write(client, LEASE, released, locked)


def inventory(client):
    objects = {}
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
        for item in page.get("Contents", []):
            objects[item["Key"]] = item
        if page.get("IsTruncated") and not page.get("NextContinuationToken"):
            raise ValueError("格点桶清单分页不完整")
    return objects


def reclaim(client, objects, prefix, entries, pending, now, check, *, shortfall=0):
    live = {}
    for entry in entries:
        if entry.get("expires", float("inf")) > now:
            live.setdefault(prefix + location(entry), []).append(entry)
    slots = {}
    for key in objects:
        if key.startswith(prefix) and OBJECT.fullmatch(key[len(prefix):]):
            slots.setdefault(key.rsplit("/", 2)[0] + "/", []).append(key)

    obsolete = []
    deferred = []
    unverified = []

    def unused(slot, candidates):
        for row in live[slot]:
            index = prefix + index_key(row)
            data, _ = read(client, index)
            if not data or sha256(data).hexdigest() != row["indexSha256"]:
                deferred.append(slot)
                return set()
            candidates.discard(index)
            for field in json.loads(data)["fields"].values():
                candidates.discard(prefix + field_key(row, field))
        return candidates

    for slot, keys in slots.items():
        candidates = {key for key in keys if key not in pending
                      and objects[key]["LastModified"].timestamp() <= now - GRACE}
        if not candidates:
            continue
        if slot not in live:
            obsolete.extend(candidates)
            continue
        # 日常发布跳过单版本时效。发现多余索引或同名字段才核对当前引用。
        names = {key.rsplit("/", 1)[1] for key in keys}
        indexes = {prefix + index_key(row) for row in live[slot]}
        if len(names) == len(keys) and all(k in indexes for k in keys if k.endswith("/index.json")):
            if shortfall > 0:
                unverified.append((slot, candidates))
            continue
        obsolete.extend(unused(slot, candidates))

    # 同一时效可能残留未发布的异名字段。常规清理仍不足时才追加索引读取。
    if unverified:
        shortfall -= sum(objects[key]["Size"] for key in obsolete)
        for slot, candidates in unverified:
            if shortfall <= 0:
                break
            check()
            removable = unused(slot, candidates)
            obsolete.extend(removable)
            shortfall -= sum(objects[key]["Size"] for key in removable)
    for start in range(0, len(obsolete), 1000):
        check()
        batch = obsolete[start:start+1000]
        result = client.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in batch]})
        if result.get("Errors"):
            raise OSError("格点旧对象清理不完整")
        for key in batch:
            del objects[key]
    return len(obsolete), deferred


def publish(client, folder, model, run_id, lead, sources, fields, *, budget=BUDGET):
    prefix = PREFIX[model] + "/"
    catalog = prefix + "available.json"
    with exclusive(client) as check:
        now = datetime.now(timezone.utc)
        previous, tag = read(client, catalog)
        entries, history, current = read_catalog(previous, model, run_id, lead)
        if folder:
            raw = (folder / "index.json").read_bytes()
        else:
            if not current:
                raise NeedsGridData("复用地图缺少格点，需按原资料版本补生成")
            raw, _ = read(client, prefix + index_key(current))
            if not raw or sha256(raw).hexdigest() != current["indexSha256"]:
                raise NeedsGridData("格点索引缺失或损坏")
        entry, rows = check_index(raw, model, run_id, lead, sources, fields)
        if not folder and current != entry:
            raise ValueError("格点与当前目录版本不一致")
        merged, history = merge(entries, entry, model, now, history)
        body = encode(dict(version=1, model=model, entries=merged, history=history))
        objects = inventory(client)
        index = prefix + index_key(entry)
        targets = {prefix + field_key(entry, f): f for f in rows.values()}
        extra = sum(f["bytes"] for key, f in targets.items() if key not in objects)
        required = extra + len(body) + len(raw)
        # 首次发布或目录意外缺失时，不凭空目录推断历史对象可删。
        removed, deferred = (0, [])
        if entries:
            shortfall = sum(o["Size"] for o in objects.values()) + required - budget
            removed, deferred = reclaim(client, objects, prefix, entries, {*targets, index},
                                        now.timestamp(), check, shortfall=shortfall)
        peak = sum(o["Size"] for o in objects.values()) + required
        if peak > budget:
            raise OSError("格点桶合计容量不足")

        def upload(key):
            field = targets[key]
            if key in objects:
                data, _ = read(client, key)
                if data is None or sha256(data).hexdigest() != field["sha256"]:
                    raise ValueError("已发布格点摘要不符，停止切换")
                return 0
            if not folder:
                raise NeedsGridData("缺少格点字段，需按原资料版本补生成")
            data = checked_payload(folder, field)
            check()
            write(client, key, data, None)
            if read(client, key)[0] != data:
                raise OSError("格点上传回读失败")
            return 1

        with ThreadPoolExecutor(max_workers=6) as pool:
            uploaded = sum(pool.map(upload, targets))
        if index not in objects:
            check()
            write(client, index, raw, None)
        if read(client, index)[0] != raw:
            raise OSError("格点索引回读失败")
        if previous != body:
            check()
            write(client, catalog, body, tag)
            if read(client, catalog)[0] != body:
                raise OSError("格点目录回读失败")
        return dict(status="published", revision=entry["revision"], uploaded=uploaded,
                    peakBytes=peak, removed=removed, cleanupDeferred=deferred)


def failure(error):
    # 运行器日志不记录凭据、签名请求、上游响应或本机路径。
    detail = str(error) if type(error) in (NeedsGridData, ValueError, TimeoutError, OSError) else type(error).__name__
    return dict(status="failed", reason=detail[:180])
