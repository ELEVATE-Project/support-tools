"""
Build bulk-upload CSVs from the Google Sheet (English section of every tab).

    python3 build_bihar_bulk_upload.py [SHEET_ID]

Outputs: a NEW folder  outputs/run_<date>_<time>/  is created on every run (old runs are never overwritten):
  Bulk_upload_bihar.csv            all rows, one file
  Bulk_upload_bihar_review.xlsx    all rows, rows needing review highlighted + comment
  Bulk_upload_bihar_review.csv     only the rows needing review
  district_wise_csv/               one CSV per district (the files you upload)
"""
import csv, glob, re, sys, os, collections, shutil, urllib.request
HERE = os.path.dirname(os.path.abspath(__file__))
SHEET_ID = sys.argv[1] if len(sys.argv) > 1 else "18e6pt51m9CXO3Mfo9-L4lrHYG9atSg31dst90jMhDLM"
import datetime
OUT = f"{HERE}/outputs/run_{datetime.datetime.now():%Y-%m-%d_%H-%M-%S}"   # a NEW folder on every run
os.makedirs(OUT)
TAB_DIR = f"{OUT}/sheet_tabs"
DEFAULTS = {"password": "Password@123", "roles": "mentee", "professional_role": "womenLeader"}
COLS = ["name","phone","phone_code","email","username","password","roles","professional_role","state","district","block","organisation"]

# ---- 1. download every tab of the sheet as CSV (sheet must be viewable by link) ----
def fetch(url):
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=60).read()
html = fetch(f"https://docs.google.com/spreadsheets/d/{SHEET_ID}/htmlview").decode("utf-8", "ignore")
gids = list(dict.fromkeys(re.findall(r'gid: "(\d+)"', html)))
shutil.rmtree(TAB_DIR, ignore_errors=True); os.makedirs(TAB_DIR)
for g in gids:
    open(f"{TAB_DIR}/tab_{g}.csv", "wb").write(fetch(f"https://docs.google.com/spreadsheets/d/{SHEET_ID}/export?format=csv&gid={g}"))
print("tabs downloaded:", len(gids))

# ---- 2. API data (run fetch_entities.py first to refresh) ----
api = [x for x in csv.DictReader(open(f"{HERE}/state_district_block_externalId.csv", encoding="utf-8")) if x["state"] == "Bihar"]
STATE_ID = api[0]["state_externalId"]
DIST = {x["district"]: x["district_externalId"] for x in api}
BLK = {(x["district"], x["block"]): x["block_externalId"] for x in api}
BLK_NAME = {x["block_externalId"]: x["block"] for x in api}

# organisations from the API (externalId like org06)
import json
_req = urllib.request.Request("https://authenticate.shikshagraha.api.shikshalokam.org/entity-management/v1/entities/entityListBasedOnEntityType?entityType=organisation",
    headers={"tenantid": "shikshagraha", "origin": "https://authenticate.shikshagraha.shikshalokam.org",
             "referer": "https://authenticate.shikshagraha.shikshalokam.org/", "User-Agent": "Mozilla/5.0"})
ORG = {o["name"].strip(): o["externalId"] for o in json.load(urllib.request.urlopen(_req, timeout=60))["result"]}
# sheet organisation (lower-case, punctuation removed) -> API organisation name. ADD NEW ENTRIES HERE.
ORG_ALIAS = {"deepmala sanstha kaimur": "Deepmala Sanstha", "deepmala sanstha": "Deepmala Sanstha",
             "hamari drishti gaya": "Humari Drishti Sanstha", "hamari drishti": "Humari Drishti Sanstha",
             "jyoti mahila samakhya": "Jyoti Mahila Samakhya", "jyoti mahila samakhya muzaffarpur": "Jyoti Mahila Samakhya",
             "pragati ek prayas": "Pragati Ek Prayas",
             "samriddhi sanstha rohtas": "Samriddhi Sanstha", "samriddhi sanstha": "Samriddhi Sanstha",
             "srishti mahila samakhya sheohar": "Sristhti Mahila Samakhya", "srishti mahila samakhya": "Sristhti Mahila Samakhya",
             "swadha mahila samakhya": "Swadha Mahila Samakhya"}
ORG_NAME = {v: k for k, v in ORG.items()}

# sheet (English) spelling -> API spelling. ADD NEW ENTRIES HERE when the review file says "unknown ...".
DIST_ALIAS = {"Aurangabad": "Aurangabad (Bihar)", "East Champaran": "E. Champaran",
              "Kaimur": "Kaimur (Bhabua)", "West Champaran": "W Champaran"}
BLK_ALIAS = {"Banke Bazar": "Bankey Bazar", "Bathani": "Neem Chak Bathani", "Gaya Sadar": "Gaya Town C.D.Block",
             "Khizarsarai": "Khizersarai", "Mohra": "Mohara", "Tekari": "Tikari", "Jehanabad Sadar": "Jehanabad",
             "Nuaon": "Nuwaw", "Dighalbank": "Dighal Bank", "Akhori Gola": "Akodhigola", "Nauhatta": "Nawhatta",
             "Piprahi": "Piprarhi", "Bairganiya": "Bairgania", "Rinnisaidpur": "Runni Saidpur",
             "Bagaha - 1": "Bagaha-I", "Bagaha - 2": "Bagaha-Ii (Sidhaw)", "Yogapatti": "Jogapatti"}
# Hindi block -> API block (only used when a tab's English section has no Block column, e.g. Muzaffarpur)
HI_BLK = {"कुढनी": "Kurhani", "मड़वन": "Marwan", "कटरा": "Katra", "सकरा": "Sakra", "बांद्रा": "Bandra",
          "मुसहरी": "Mushari", "मुरौल": "Moraul", "पारू": "Paroo", "बोचहाँ": "Bochaha", "औराई": "Aurai",
          "कांटी": "Kanti", "मोतीपुर": "Motipur", "सरैया": "Saraiya", "मीनापुर": "Minapur", "साहेबगंज": "Sahebganj",
          "पूसा": "Pusa", "भगवानपुर": "Bhagwanpur", "पटेरी बेलसर": "Patedhi Belsar", "गौरोल": "Goraul",
          "गौरुल": "Goraul", "राजापाकर": "Rajapakar", "महुआ": "Mahua"}
# (tab gid, Sr. No) whose Hindi row is a different person / missing -> block left blank
NO_BLOCK = {("1017942831", s) for s in ("40", "78", "79", "80", "81")}

def clean_phone(raw):
    p = re.sub(r"[\s,]", "", raw)
    if re.fullmatch(r"91[6-9]\d{9}", p): return p[2:], "removed 91 prefix"
    if re.fullmatch(r"[6-9]\d{9}", p): return p, ("" if p == raw else "removed spaces/commas")
    return "", "invalid phone, left blank"

# ---- 3. parse English section of each tab ----
pad = lambda x: (x + [""] * 9)[:9]
rows, review = [], []
for f in sorted(glob.glob(f"{TAB_DIR}/tab_*.csv")):
    tab = os.path.basename(f)[4:-4]
    r = list(csv.reader(open(f, encoding="utf-8")))
    hdr = [i for i, x in enumerate(r) if x and x[0].strip().lower().startswith("sr")]
    if len(hdr) < 2: print("skipping tab (no Hindi+English sections):", tab); continue
    hind = {pad(x)[0].strip(): pad(x) for x in r[hdr[0]+1:hdr[1]] if len(x) > 3 and x[1].strip()}
    for x in (pad(x) for x in r[hdr[1]+1:] if len(x) > 3 and x[1].strip()):
        sr, name, code, phone_raw, org, state, dist, blk = [c.strip() for c in x[:8]]
        notes = []
        phone, note = clean_phone(phone_raw)
        if note: notes.append(f"phone '{phone_raw}': {note}")
        d_api = DIST_ALIAS.get(dist, dist)
        org_key = re.sub(r"[^a-z ]", "", org.lower()).strip()
        org_id = ORG.get(ORG_ALIAS.get(org_key, ""), "")
        if not org_id: notes.append(f"unknown organisation '{org}' - add to ORG_ALIAS")
        block_id, dist_id, given_blk = "", DIST.get(d_api, ""), blk
        if not dist_id:
            notes.append(f"unknown district '{dist}' - add to DIST_ALIAS")
        elif blk:
            block_id = BLK.get((d_api, BLK_ALIAS.get(blk, blk)), "")
            if not block_id: notes.append(f"unknown block '{blk}' in {d_api} - add to BLK_ALIAS")
        else:  # no block in English section -> try Hindi row (paired by Sr. No and phone)
            h = hind.get(sr)
            if (tab, sr) in NO_BLOCK or h is None or h[3].strip() != phone_raw:
                notes.append("block unknown - Hindi row missing or a different person; add block")
            elif h[7].strip() not in HI_BLK:
                notes.append(f"unknown Hindi block '{h[7].strip()}' - add to HI_BLK")
            else:
                given_blk = h[7].strip() + " (Hindi row)"
                block_id = BLK.get((d_api, HI_BLK[h[7].strip()]), "")
                if not block_id: notes.append("Hindi block not found in district")
        rows.append([name, phone, "+91", "", "", DEFAULTS["password"], DEFAULTS["roles"],
                     DEFAULTS["professional_role"], STATE_ID, dist_id, block_id, org_id])
        review.append([tab, sr, org, dist, blk, notes, state, given_blk, d_api if dist_id else "", BLK_NAME.get(block_id, ""), org, ORG_NAME.get(org_id, ""), phone_raw])

cnt = collections.Counter(r[1] for r in rows if r[1])
for r, rv in zip(rows, review):
    if cnt.get(r[1], 0) > 1: rv[5].append(f"duplicate phone {r[1]} appears {cnt[r[1]]} times")

# rows with a missing/invalid phone or a duplicated phone are NOT put in the upload files (still listed in the review files)
excluded = [not r[1] or cnt.get(r[1], 0) > 1 for r in rows]
for ex, rv in zip(excluded, review):
    if ex: rv[5].append("EXCLUDED from upload files until fixed")
up_rows = [r for r, ex in zip(rows, excluded) if not ex]

# ---- 4. write outputs ----
def write(path, header, data):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh); w.writerow(header); w.writerows(data)
write(f"{OUT}/Bulk_upload_bihar.csv", COLS, up_rows)
write(f"{OUT}/Bulk_upload_bihar_review.csv", COLS + ["tab_gid","sheet_sr_no","sheet_organisation","sheet_district","sheet_block","review_comment"],
      [r + rv[:5] + ["; ".join(rv[5])] for r, rv in zip(rows, review) if rv[5]])
write(f"{OUT}/Bulk_upload_bihar_EXCLUDED_users.csv", ["name","phone_in_sheet","organisation","sheet_district","sheet_block","tab_gid","sheet_sr_no","reason"],
      [[r[0], rv[12], rv[2], rv[3], rv[4], rv[0], rv[1], "; ".join(n for n in rv[5] if not n.startswith("EXCLUDED"))]
       for r, rv, ex in zip(rows, review, excluded) if ex])
out = f"{OUT}/district_wise_csv"; os.makedirs(out)
dname = {v: k for k, v in DIST.items()}
by = collections.defaultdict(list)
for r in up_rows: by[r[9]].append(r)
for d, rs in by.items():
    n = (dname.get(d, "unknown")).replace(" (Bihar)", "").replace(" (Bhabua)", "").replace(". ", "_").replace(" ", "_")
    write(f"{out}/Bulk_upload_{n}_{d or 'NA'}.csv", COLS, rs)

from openpyxl import Workbook
from openpyxl.styles import PatternFill
from openpyxl.comments import Comment
XCOLS = COLS + ["state (as given in sheet)", "district (as given in sheet)", "block (as given in sheet)",
                "district (API name)", "block (API name)", "organisation (as given in sheet)", "organisation (API name)", "review_comment"]
wb = Workbook(); ws = wb.active; ws.title = "Bulk_upload_bihar"; ws.append(XCOLS)
yellow = PatternFill("solid", fgColor="FFFF00")
for r, rv in zip(rows, review):
    ws.append(r + [rv[6], rv[3], rv[7], rv[8], rv[9], rv[10], rv[11], "; ".join(rv[5])])
    for c in (2, 9, 10, 11, 12): ws.cell(ws.max_row, c).number_format = "@"
    if rv[5]:
        for c in ws[ws.max_row]: c.fill = yellow
        ws.cell(ws.max_row, 1).comment = Comment("; ".join(rv[5]), "review")
from openpyxl.styles import Font
for c in ws[1]: c.font = Font(bold=True)
for col, w in zip("ABCDEFGHIJKLMNOPQRSTU", [18,13,10,8,8,14,9,10,7,9,9,12,22,22,22,20,20,32,28,70]): ws.column_dimensions[col].width = w
ws.freeze_panes = "B2"
wb.save(f"{OUT}/Bulk_upload_bihar_review.xlsx")
print(f"upload rows {len(up_rows)} (excluded {sum(excluded)}) | sheet rows {len(rows)} | rows to review {sum(1 for rv in review if rv[5])} | district files {len(by)}")

# ---- 5. self-check of the upload files; the run FAILS loudly if anything is wrong ----
ids_ok = {(x["state_externalId"], x["district_externalId"], x["block_externalId"]) for x in api}
org_ids = set(ORG.values())
problems, seen_phone, total = [], set(), 0
for f in sorted(glob.glob(f"{out}/*.csv")):
    for i, x in enumerate(csv.DictReader(open(f, encoding="utf-8")), 2):
        total += 1
        where = f"{os.path.basename(f)} line {i} ({x['name']})"
        if list(x.keys()) != COLS: problems.append(f"{where}: wrong columns")
        if not x["name"].strip(): problems.append(f"{where}: empty name")
        if not re.fullmatch(r"[6-9]\d{9}", x["phone"]): problems.append(f"{where}: bad phone {x['phone']!r}")
        if x["phone"] in seen_phone: problems.append(f"{where}: duplicate phone {x['phone']}")
        seen_phone.add(x["phone"])
        if x["phone_code"] != "+91": problems.append(f"{where}: phone_code {x['phone_code']!r}")
        if (x["password"], x["roles"], x["professional_role"]) != (DEFAULTS["password"], DEFAULTS["roles"], DEFAULTS["professional_role"]):
            problems.append(f"{where}: password/roles/professional_role not default")
        if x["organisation"] not in org_ids: problems.append(f"{where}: organisation {x['organisation']!r} not in API")
        if x["block"]:
            if (x["state"], x["district"], x["block"]) not in ids_ok: problems.append(f"{where}: state/district/block ids do not belong together")
        elif (x["state"], x["district"]) not in {(a, b) for a, b, _ in ids_ok}: problems.append(f"{where}: state/district not in API")
if total != len(up_rows): problems.append(f"row count mismatch: district files {total} vs expected {len(up_rows)}")
if problems:
    print("SELF-CHECK FAILED:"); [print(" -", p) for p in problems]; sys.exit(1)
print(f"SELF-CHECK PASSED: {total} rows, valid ids, unique valid phones, defaults correct")
print("Output folder:", OUT)
