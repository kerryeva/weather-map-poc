"""在地图分片结束后，仅处理已发布时效。旧处理器和首图任务不走此入口。"""

import argparse
import json
from pathlib import Path

import requests

import batch
import grid_r2


def upload(client, report, output, *, repair=False):
    model = report["processing"]["model"]
    if report["mode"] != "r2" or report["processing"]["profile"] != "full":
        raise ValueError("格点只跟随完整产品发布")
    definition = batch.product_definition(model, "full")
    results = []
    for manifest in report["times"]:
        lead = manifest["lead"]
        try:
            if manifest["model"] != model or not batch.valid_time_manifest(
                    manifest, definition, lead, report["processing_sha256"]):
                raise ValueError("地图版本不符")
            args = batch.forecast_inputs(output, report["run_id"], manifest, definition)
            try:
                result = grid_r2.publish(client, *args)
            except grid_r2.NeedsGridData:
                if not repair or args[0] or not manifest.get("resumed"):
                    raise
                candidates = {k: [v] for k, v in report["source_metadata"].items()}
                _, plan, _ = batch.model_plan(definition, candidates, [lead])
                with requests.Session() as session:
                    packed = batch.repair_forecast(plan[0], definition, manifest, output, [], session)
                args = batch.forecast_inputs(output, report["run_id"], manifest, definition, packed)
                result = grid_r2.publish(client, *args)
                result["regenerated"] = True
        except Exception as exc:
            result = grid_r2.failure(exc)
        results.append(dict(lead=lead, **result))
        print(model, lead, result, flush=True)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--grid-repair", action="store_true", help="仅补生成复用地图缺失的同版格点")
    args = parser.parse_args()
    report = json.loads(args.report.read_bytes())
    results = upload(grid_r2.connect(), report, args.output, repair=args.grid_repair)
    if any(r["status"] != "published" for r in results):
        raise SystemExit("部分预报格点未发布，地图结果保留")
