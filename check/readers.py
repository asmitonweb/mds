"""Reads Master Data with the code the three registries use: the platform's client (Crop uses it as it is, for its
check of coded values), Farmer's list reads and Livestock's list reads.

readers.py <file to write> [file to compare with]"""

import asyncio
import importlib.util
import json
import subprocess
import sys
import types
from pathlib import Path

ROOT = Path("readers")
MDS = "http://commons-services-master-data-api"


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    loaded = importlib.util.module_from_spec(spec)
    sys.modules[name] = loaded
    spec.loader.exec_module(loaded)
    return loaded


def secret():
    done = subprocess.run(["kubectl", "-n", "agristack", "get", "secret", "master-data", "-o",
                           "go-template={{.data.client_secret | base64decode}}"], capture_output=True, text=True, check=True)
    return done.stdout


async def main(target, before=None):
    platform = module("platform_client", ROOT / "master_data_client.py")
    client = platform.MasterDataClient(platform.MasterDataClientConfig(
        base_url=MDS, token_url="http://commons-keycloak/realms/staff/protocol/openid-connect/token",
        client_id="master-data", client_secret=secret()))
    package, helpers = types.ModuleType("openg2p_registry_core"), types.ModuleType("openg2p_registry_core.helpers")
    helpers.get_master_data_client = lambda: client
    helpers.MasterDataNotFound = platform.MasterDataNotFound
    package.helpers = helpers
    sys.modules.update({"openg2p_registry_core": package, "openg2p_registry_core.helpers": helpers})
    farmer = module("farmer_reads", ROOT / "farmer_master_data.py")
    livestock = module("livestock_reads", ROOT / "livestock_master_data_lists.py")

    codes, _ = await client.all_list_codes()
    lists = [one["list_code"] for one in await client.get_lists()]
    _, levels = await client.geo_levels()
    units = await client.geo_units()
    result = {"crop": {code: sorted(values) for code, values in codes.items()}, "farmer": {}, "livestock": {}}
    for code in lists:
        answer = await farmer.MasterDataReads()._post("/attributes/get_attribute_values", {"attribute_id": code})
        result["farmer"][code] = {row["value_code"]: row["value_display"] for row in answer["attribute_values"]}
        rows = await livestock.get_list(code)
        assert rows is not None, f"Livestock could not read {code}"
        result["livestock"][code] = {row["value_code"]: [row["display"], row["parent_code"], sorted(row["attributes"])]
                                     for row in rows.values()}
    last = units[-1]["unit_id"]
    result["places"] = {"levels": len(levels), "units": len(units),
                        "farmer": await farmer.MasterDataReads().get_geo_hierarchy(last),
                        "livestock": await livestock.geo_chain(last)}
    await client.aclose()
    Path(target).parent.mkdir(parents=True, exist_ok=True)
    Path(target).write_text(json.dumps(result, ensure_ascii=False, sort_keys=True), encoding="utf-8")
    print(f"{len(lists)} lists, {sum(map(len, result['farmer'].values()))} values, {len(units)} places read by all three")
    if not before:
        return
    old = json.loads(Path(before).read_text(encoding="utf-8"))
    failed = [] if old["places"] == result["places"] else ["places"]
    for reader in ("farmer", "livestock"):
        for code, values in old[reader].items():
            for value, data in values.items():
                now = result[reader].get(code, {}).get(value)
                extra = {"mds_id", "certification_status"}
                if reader == "livestock" and now:
                    now, data = now[:2] + [sorted(set(now[2]) - extra)], data[:2] + [sorted(set(data[2]) - extra)]
                if now != data:
                    failed.append((reader, code, value, data, now))
        print(f"  {reader}: new " + str({c: sorted(set(v) - set(old[reader].get(c, {}))) for c, v in result[reader].items()
                                         if set(v) - set(old[reader].get(c, {}))}))
    with_id = sorted(c for c, v in result["livestock"].items() if any("mds_id" in row[2] for row in v.values()))
    print("  lists whose values carry mds_id:", with_id)
    missing = [c for c, v in old["crop"].items() if set(v) - set(result["crop"].get(c, []))]
    print(("FAIL " if failed or missing else "PASS ") + "the registries still read every value as before", failed[:10], missing)
    if failed or missing:
        sys.exit(1)


asyncio.run(main(*sys.argv[1:]))
