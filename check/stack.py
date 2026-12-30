"""Checks Master Data in the throwaway cluster. Service names resolve through /etc/hosts and port-forwards."""

import hashlib
import html
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

MDS = "http://commons-services-master-data-api"
KEYCLOAK = "http://commons-keycloak"
CLIENT = "check-direct"
USERS = {"maker": ["MASTER_DATA_ADMIN"], "approver": ["MASTER_DATA_APPROVER"], "nobody": []}
CATALOGUES = ("CROP_COMMODITY", "SEED_VARIETY", "LIVESTOCK_BREED", "INPUT_CATALOG")
FAILED = []
TOKENS = {}


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  [{str(detail)[:600]}]" if detail and not ok else ""), flush=True)
    if not ok:
        FAILED.append(name)


def http(url, data=None, headers=None, method=None):
    request = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=120) as answer:
            return answer.status, answer.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def sql(statement, database="master_data"):
    command = ["kubectl", "-n", "agristack", "exec", "-i", "commons-postgresql-0", "--", "env",
               f"PGPASSWORD={os.environ['PG_PASSWORD']}", "psql", "-U", "postgres", "-d", database, "-v",
               "ON_ERROR_STOP=1", "-At"]
    done = subprocess.run(command, input=statement, capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(done.stderr[-1500:])
    return done.stdout.strip()


def form(url, **fields):
    status, body = http(url, urllib.parse.urlencode(fields).encode())
    return json.loads(body) if status == 200 else sys.exit(f"{url}: {status} {body[:300]}")


def users():
    admin = form(f"{KEYCLOAK}/realms/master/protocol/openid-connect/token", grant_type="password", client_id="admin-cli",
                 username="admin", password=os.environ["KC_PASSWORD"])["access_token"]
    base = f"{KEYCLOAK}/admin/realms/staff"

    def api(method, path, body=None):
        status, raw = http(base + path, json.dumps(body).encode() if body is not None else None,
                           {"Authorization": f"Bearer {admin}", "Content-Type": "application/json"}, method)
        if status not in (200, 201, 204, 409):
            sys.exit(f"{method} {path}: {status} {raw[:300]}")
        return json.loads(raw) if raw else None

    api("POST", "/clients", {"clientId": CLIENT, "publicClient": True, "directAccessGrantsEnabled": True,
                             "standardFlowEnabled": False, "fullScopeAllowed": True})
    master_data = api("GET", "/clients?clientId=master-data")[0]["id"]
    for name, roles in USERS.items():
        api("POST", "/users", {"username": f"check-{name}", "enabled": True, "emailVerified": True, "firstName": "Check",
                               "lastName": name, "email": f"{name}@check.example.org",
                               "credentials": [{"type": "password", "value": os.environ["USER_PASSWORD"],
                                                "temporary": False}]})
        user = api("GET", f"/users?exact=true&username=check-{name}")[0]["id"]
        given = [api("GET", f"/clients/{master_data}/roles/{role}") for role in roles]
        if given:
            api("POST", f"/users/{user}/role-mappings/clients/{master_data}", given)
    print("users ready")


def token(name):
    kept = TOKENS.get(name)
    if not kept or kept[1] < time.time():
        answer = form(f"{KEYCLOAK}/realms/staff/protocol/openid-connect/token", grant_type="password", client_id=CLIENT,
                      username=f"check-{name}", password=os.environ["USER_PASSWORD"], scope="openid")
        TOKENS[name] = kept = (answer["access_token"], time.time() + answer["expires_in"] - 30)
    return kept[0]


def raw_call(path, payload, user="maker", page=None):
    body = {"request_payload": payload, **({"pagination_request": page} if page else {})}
    envelope = {"request_header": {"sender_app_mnemonic": "check", "sender_app_url": "", "request_id": str(uuid.uuid4()),
                                   "request_timestamp": "2026-01-01T00:00:00"}, "request_body": body}
    headers = {"Content-Type": "application/json", "Cookie": "X-CSRF-Token=check", "X-CSRF-Token": "check"}
    if user:
        headers["Authorization"] = f"Bearer {token(user)}"
    status, raw = http(MDS + path, json.dumps(envelope).encode(), headers)
    try:
        answer = json.loads(raw)
    except ValueError:
        answer = {"raw": raw.decode(errors="replace")[:300]}
    ok = status == 200 and (answer.get("response_header") or {}).get("response_status", "").upper() == "SUCCESS"
    return ok, status, answer


def call(path, payload, user="maker", page=None):
    ok, status, answer = raw_call(path, payload, user, page)
    if not ok:
        raise RuntimeError(f"{path} {payload if len(str(payload)) < 300 else ''}: {status} {str(answer)[:500]}")
    return answer["response_body"]


def pages(path, payload, key=None):
    rows, number = [], 1
    while True:
        body = call(path, payload, page={"current_page": number, "page_size": 1000})
        found = body["response_payload"][key] if key else body["response_payload"]
        rows += found
        if len(found) < 1000:
            return rows
        number += 1


def dump(path, value):
    Path(path).write_text(json.dumps(value, indent=1, sort_keys=True, ensure_ascii=False), encoding="utf-8")


def tables():
    """Every table without our columns: row count and a checksum over all rows."""
    names = sql("SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE' "
                "ORDER BY 1").split()
    result = {}
    for name in names:
        ours = {"g2p_attributes": "- 'table_type'", "g2p_geo_version_units": "- 'attributes'",
                "g2p_geo_level_values": "- 'attributes'",
                "g2p_catalogue_state": "- 'updated_at'"}.get(name, "")
        result[name] = sql(f"SELECT count(*) || ' ' || coalesce(md5(string_agg(h, '' ORDER BY h)), '') FROM "
                           f"(SELECT md5((to_jsonb(t) {ours})::text) AS h FROM {name} t) x")
    return result


def schema():
    """Columns, triggers, functions, indexes and constraints of the public schema."""
    parts = {
        "columns": "SELECT table_name||'.'||column_name||' '||data_type||' '||is_nullable||' '||coalesce(column_default,'') "
                   "FROM information_schema.columns WHERE table_schema='public' ORDER BY 1",
        "triggers": "SELECT tgrelid::regclass||' '||pg_get_triggerdef(oid)||' '||tgenabled::text FROM pg_trigger WHERE NOT tgisinternal ORDER BY 1",
        "functions": "SELECT p.proname||' '||md5(pg_get_functiondef(p.oid)) FROM pg_proc p JOIN pg_namespace n ON "
                     "n.oid=p.pronamespace LEFT JOIN pg_depend d ON d.objid=p.oid AND d.deptype='e' WHERE "
                     "n.nspname='public' AND d.objid IS NULL AND p.prokind='f' ORDER BY 1",
        "indexes": "SELECT indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY 1",
        "constraints": "SELECT conrelid::regclass||' '||conname||' '||pg_get_constraintdef(oid) FROM pg_constraint WHERE "
                       "connamespace='public'::regnamespace ORDER BY 1",
    }
    return {name: sql(statement).splitlines() for name, statement in parts.items()}


def snapshot(folder):
    out = Path(folder)
    out.mkdir(parents=True, exist_ok=True)
    dump(out / "tables.json", tables())
    dump(out / "schema.json", schema())
    lists = call("/catalogue/get_lists", {"include_unpublished": False})["response_payload"]["lists"]
    dump(out / "catalogue-lists.json", lists)
    codes = sorted(one["list_code"] for one in lists)
    ids = {one["list_code"]: one["list_id"] for one in lists}

    def one_list(code):
        payload = {"list_code": code, "version": "latest"}
        return code, {
            "list": call("/catalogue/get_list", payload)["response_payload"],
            "values": pages("/catalogue/get_list_values", {**payload, "include_inactive": True}, "values"),
            "attribute_values": pages("/attributes/get_attribute_values", {"attribute_id": ids[code]}),
        }

    token("maker")
    with ThreadPoolExecutor(6) as pool:
        read = dict(pool.map(one_list, codes))
    dump(out / "catalogue-values.json", read)
    dump(out / "attributes.json", call("/attributes/get_all_attributes", {})["response_payload"])
    dump(out / "catalogue-geo-levels.json", call("/catalogue/get_geo_levels", {"version": "latest"})["response_payload"])
    dump(out / "catalogue-geo-units.json", pages("/catalogue/get_geo_units", {"version": "latest"}, "units"))
    levels = call("/geo/get_all_geo_levels", {})["response_payload"]
    dump(out / "geo.json", {one["level_id"]: call("/geo/get_geo_level_values", {"level_id": one["level_id"]})[
        "response_payload"] for one in levels} | {"levels": levels})

    def public(path):
        status, body = http(MDS + "/public" + path)
        return path, [status, hashlib.sha256(body).hexdigest(), body.decode(errors="replace")[:4000]]

    paths = ["/catalog", "/datasets", "/geography", "/geography/levels", "/releases"]
    paths += [f"/datasets/{urllib.parse.quote(code)}{kind}" for code in codes
              for kind in ("", "/entries", "/download.csv", "/download.json", "/skos")]
    paths += [f"/geography/levels/{urllib.parse.quote(one['level_mnemonic'])}/units.csv" for one in levels]
    with ThreadPoolExecutor(6) as pool:
        dump(out / "public.json", dict(pool.map(public, paths)))
    print(f"{folder}: {len(codes)} lists, {sum(len(r['values']) for r in read.values())} values, "
          f"places {sql('SELECT count(*) FROM g2p_geo_level_values')}, "
          f"public {sum(1 for one in json.loads((out / 'public.json').read_text()).values() if one[0] == 200)}/{len(paths)} ok")


def differences(before, after, path=""):
    if isinstance(before, dict) and isinstance(after, dict):
        for key in sorted(set(before) | set(after)):
            if key not in before:
                yield f"{path}.{key}", "new", after[key]
            elif key not in after:
                yield f"{path}.{key}", "gone", before[key]
            else:
                yield from differences(before[key], after[key], f"{path}.{key}")
    elif isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
        for number, (one, two) in enumerate(zip(before, after)):
            yield from differences(one, two, f"{path}[]" if isinstance(one, dict) else f"{path}[{number}]")
    elif before != after:
        yield path, "changed", f"{str(before)[:150]} -> {str(after)[:150]}"


def compare(first, second, *allowed):
    """allowed: patterns for 'file:path kind' differences that are expected."""
    for file in sorted(path.name for path in Path(first).glob("*.json")):
        before, after = (json.loads(Path(folder, file).read_text(encoding="utf-8")) for folder in (first, second))
        if file == "schema.json":
            before = {k: sorted(v) for k, v in before.items()}
            after = {k: sorted(v) for k, v in after.items()}
            found = {f".{k} {word} {line}": 1 for k in before for word, lines in
                     (("new", set(after[k]) - set(before[k])), ("gone", set(before[k]) - set(after[k]))) for line in lines}
        else:
            found = {}
            for path, kind, value in differences(before, after):
                found.setdefault(f"{path} {kind}", []).append(str(value)[:200])
            found = {key: len(value) if len(value) > 1 else value[0] for key, value in found.items()}
        unexpected = [key for key in found if not any(re.match(one, f"{file}:{key}") for one in allowed)]
        for key, value in list(found.items())[:40]:
            print(f"  {file}:{key}  ({value})")
        check(f"{second} against {first}: {file} is the same apart from what is expected", not unexpected, unexpected[:10])


def access():
    read, write = ("/catalogue/get_lists", {}), ("/catalogue/create_list_draft", {"list_code": "GENDER"})
    check("no token: reading is refused", raw_call(*read, user=None)[1] == 401)
    status, body = http(MDS + read[0], b"{}", {"Content-Type": "application/json", "Authorization": "Bearer standalone"})
    check("a made-up token is refused", status in (400, 401, 403), (status, body[:200]))
    check("a user without a role can read, as the registries do", raw_call(*read, user="nobody")[0])
    check("a user without a role cannot edit", raw_call(*write, user="nobody")[1] == 403)
    check("an approver cannot edit", raw_call(*write, user="approver")[1] == 403)
    check("an administrator can read", raw_call(*read, user="maker")[0])


def hop(url, cookies, data=None, host=None, method=None):
    """One request without following redirects; keeps cookies by hand (the real ones are for https)."""
    class Stay(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *_):
            return None

    headers = {"Cookie": "; ".join(f"{k}={v}" for k, v in cookies.items())}
    if host:
        headers.update({"Host": host, "X-Forwarded-Proto": "https"})
    if isinstance(data, dict):
        headers["Content-Type"] = "application/json"
        data = json.dumps(data).encode()
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        answer = urllib.request.build_opener(Stay).open(request, timeout=60)
    except urllib.error.HTTPError as error:
        answer = error
    for line in answer.headers.get_all("Set-Cookie") or []:
        name, _, value = line.split(";")[0].partition("=")
        cookies[name.strip()] = value
    return answer.status, answer.headers.get("Location"), answer.read().decode(errors="replace")


def sign_in(name):
    """The way a person signs in: screen -> IAM -> Keycloak form -> IAM -> cookies for the screen."""
    ui, home, cookies = "http://commons-services-master-data-ui", "https://master-data.check.example.org/", {}
    status, target, body = hop(f"{ui}/api/login?redirect_uri={urllib.parse.quote(home)}", {})
    check(f"{name}: the screen sends to Keycloak", bool(target) and "/realms/staff/" in target, (status, target, body))
    keycloak = {}
    status, _, page = hop(target, keycloak)
    action = html.unescape(re.search(r'action="([^"]+)"', page)[1])
    status, target, page = hop(action, keycloak, urllib.parse.urlencode(
        {"username": f"check-{name}", "password": os.environ["USER_PASSWORD"], "credentialId": ""}).encode())
    check(f"{name}: Keycloak accepts the password", status in (302, 303) and "/auth/callback" in (target or ""),
          (status, target, page[:200]))
    back = urllib.parse.urlsplit(target)
    status, target, body = hop(f"http://commons-services-iam-staff-portal-api{back.path}?{back.query}", cookies, host=back.netloc)
    check(f"{name}: IAM signs in and leads back", status in (302, 303, 307) and (target or "").startswith(home) and cookies,
          (status, target, body[:200]))
    status, _, body = hop(f"{ui}/api/me", cookies)
    check(f"{name}: the screen knows who is signed in", status == 200 and f"check-{name}" in body, (status, body))
    status, _, body = hop(f"{ui}/api/permissions", cookies)
    print(f"  {name} permissions: {status} {body[:300]}")
    return cookies


def screens():
    ui = "http://commons-services-master-data-ui"
    for _ in range(40):  # the old pod leaves the service a little after the new one is ready
        try:
            if urllib.request.urlopen(ui, timeout=5).status == 200:
                break
        except OSError:
            time.sleep(3)
    time.sleep(10)
    for path in ("/api/me", "/api/permissions"):
        status, _, body = hop(ui + path, {})
        check(f"without sign-in {path} is refused", status == 401, (status, body))
    for name in USERS:
        sign_in(name)


def awe_decide(code, version, action):
    info = call("/catalogue/get_list", {"list_code": code, "version": version})["response_payload"]
    reference = info["version"]["approval_ref"]
    deadline = time.time() + 90
    while True:
        items = call("/catalogue/awe/list_tasks_for_request", {"request_id": reference}, "approver")[
            "response_payload"]["items"]
        if items or time.time() > deadline:
            break
        time.sleep(3)
    if not items:
        raise RuntimeError(f"no AWE task for {reference}")
    task = items[0]
    payload = {"task_id": str(task.get("id") or task.get("task_id")), "action": action, "comment": "check",
               "artifact_id": f"{info['list']['list_id']}:{version}", "artifact_type": "master_data.list_version",
               "current_stage": task.get("stage_order") or 1}
    own = raw_call("/catalogue/awe/submit_task_decision", payload, "maker")
    check(f"{code}: AWE refuses the maker as approver", not own[0], own)
    call("/catalogue/awe/submit_task_decision", payload, "approver")


def state(code, version):
    ok, _, answer = raw_call("/catalogue/get_list", {"list_code": code, "version": version})
    return answer["response_body"]["response_payload"]["version"]["status"] if ok else "none"


def decide(mode, code, version, action):
    if mode == "awe":
        awe_decide(code, version, action)
    else:
        own = raw_call(f"/catalogue/{action}_draft", {"list_code": code, "decision_note": "check"}, "maker")
        check(f"{code}: the maker cannot approve", not own[0], own)
        call(f"/catalogue/{action}_draft", {"list_code": code, "decision_note": "check"}, "approver")
    want = {"approve": {"PUBLISHED"}, "reject": {"DRAFT", "REJECTED"}}[action]
    deadline = time.time() + 90
    while state(code, version) not in want and time.time() < deadline:
        time.sleep(3)
    check(f"{code} version {version}: {action} through {mode} arrives", state(code, version) in want, state(code, version))


def change(mode, code, value, ours):
    """A new value in an existing list: draft, submit, reject, submit again, approve."""
    rows = pages("/catalogue/get_list_values", {"list_code": code, "version": "latest"}, "values")
    like = next(row for row in rows if not row["value_code"].startswith("CHECK_"))
    drop = {"mds_id", "certification_status"} if ours else {"mds_id"}
    sent = {"value_code": value, "display": "Check value", "parent_code": like.get("parent_code"),
            "attributes": {k: v for k, v in (like.get("attributes") or {}).items() if k not in drop}}
    for action in ("reject", "approve"):
        draft = call("/catalogue/create_list_draft", {"list_code": code, "change_note": "check"})["response_payload"]
        version = (draft.get("draft") or draft.get("version"))["version_no"]
        call("/catalogue/upsert_draft_values", {"list_code": code, "values": [sent]})
        call("/catalogue/submit_draft", {"list_code": code, "change_note": "check"})
        decide(mode, code, version, action)
    published(code, value, version, ours)


def published(code, value, version, ours):
    rows = {r["value_code"]: r for r in pages("/catalogue/get_list_values", {"list_code": code, "version": "latest"}, "values")}
    check(f"{code}: readers get the new value {value}", value in rows)
    if ours:
        without = [k for k, r in rows.items() if not (r.get("attributes") or {}).get("mds_id")]
        check(f"{code}: every value of the new version carries mds_id", not without, without[:5])
        certified = {(r.get("attributes") or {}).get("certification_status") for r in rows.values()}
        check(f"{code}: certification_status {'on every value' if code in CATALOGUES else 'nowhere'}",
              (None not in certified) if code in CATALOGUES else certified == {None}, certified)
        ids = [(r.get("attributes") or {}).get("mds_id") for r in rows.values()]
        check(f"{code}: mds_id is unique in the list", len(ids) == len(set(ids)))
    print(f"  {code} v{version} example: {json.dumps(rows.get(value), ensure_ascii=False)[:400]}")


def new_list(mode, code, ours):
    payload = {"list_code": code, "display": f"Check {code}", "domain": "core"}
    call("/catalogue/create_list", payload)
    call("/catalogue/upsert_draft_values", {"list_code": code, "values": [{"value_code": "ONE", "display": "One"}]})
    call("/catalogue/submit_draft", {"list_code": code, "change_note": "check"})
    decide(mode, code, 1, "approve")
    published(code, "ONE", 1, ours)


def publish(mode, mark, ours, *codes):
    config = call("/catalogue/get_catalogue_config", {})["response_payload"]
    check(f"approval mode is {mode}", config.get("approval_mode") == mode, config)
    new_list(mode, f"CHECK_{mark}", ours == "ours")
    for code in codes:
        try:
            change(mode, code, f"CHECK_{mark}", ours == "ours")
        except Exception as error:  # the other lists still show their result
            check(f"{code}: new value with {ours}", False, error)


def ready():
    deadline = time.time() + 240
    while time.time() < deadline:
        try:
            if http(MDS + "/ping")[0] == 200 and raw_call("/catalogue/get_catalogue_config", {})[0]:
                return print("Master Data answers")
        except (OSError, RuntimeError):
            pass
        time.sleep(3)
    sys.exit("Master Data does not answer")


def drafts(folder):
    """What is waiting as a draft, to see what loading the pack again does."""
    Path(folder).mkdir(parents=True, exist_ok=True)
    rows = sql("SELECT coalesce(list_code, list_id) || ' v' || version_no || ' ' || status FROM g2p_list_versions "
               "WHERE status NOT IN ('PUBLISHED', 'SUPERSEDED') ORDER BY 1").splitlines()
    print("not published:", rows)


def same_schema(first, second):
    one, two = (json.loads(Path(f, "schema.json").read_text(encoding="utf-8")) for f in (first, second))
    lines = [(k, x) for k in one for x in set(one[k]) ^ set(two[k])]
    check(f"the database structure of {second} is that of {first}", not lines, lines)


def only_schema(folder):
    Path(folder).mkdir(parents=True, exist_ok=True)
    dump(Path(folder, "schema.json"), schema())


if __name__ == "__main__":
    command, *arguments = sys.argv[1:]
    globals()[command](*arguments)
    if FAILED:
        sys.exit(f"{len(FAILED)} failed: {FAILED}")
