import csv, time, requests

BASE = "https://authenticate.shikshagraha.api.shikshalokam.org/entity-management/v1/entities"
HEADERS = {
    "accept": "*/*",
    "origin": "https://authenticate.shikshagraha.shikshalokam.org",
    "referer": "https://authenticate.shikshagraha.shikshalokam.org/",
    "tenantid": "shikshagraha",
    "user-agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 18_5 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148 Safari/604.1",
}
S = requests.Session(); S.headers.update(HEADERS)

def get(url, **params):
    for i in range(4):
        try:
            r = S.get(url, params=params, timeout=60)
            if r.status_code == 200:
                return r.json()
            print("HTTP", r.status_code, url, r.text[:150])
        except requests.RequestException as e:
            print("ERR", e)
        time.sleep(2 * (i + 1))
    return None

def children(parent_id, typ):
    j = get(f"{BASE}/subEntityList/{parent_id}", type=typ)
    if not j: return []
    res = j.get("result")
    data = res.get("data") if isinstance(res, dict) else res
    return data or []

rows = []
states = (get(f"{BASE}/entityListBasedOnEntityType", entityType="state") or {}).get("result", [])
for s in states:
    for d in children(s["_id"], "district"):
        blocks = children(d["_id"], "block")
        print(s["name"], d["name"], len(blocks))
        if not blocks:
            rows.append([s["name"], s["externalId"], s["_id"], d["name"], d["externalId"], d["_id"], "", "", ""])
        for b in blocks:
            rows.append([s["name"], s["externalId"], s["_id"], d["name"], d["externalId"], d["_id"], b["name"], b["externalId"], b["_id"]])

with open("state_district_block.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["state","state_externalId","state_id","district","district_externalId","district_id","block","block_externalId","block_id"])
    w.writerows(rows)
print("rows:", len(rows))

with open("state_district_block_externalId.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["state_externalId","state","district_externalId","district","block_externalId","block"])
    for r in rows: w.writerow([r[1], r[0], r[4], r[3], r[7], r[6]])
