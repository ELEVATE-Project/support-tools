"""
Build bulk-upload CSVs for ANY state from a source sheet.

    python3 build_bulk_upload.py <SOURCE>

SOURCE is one of:
  * a Google Sheet link or id (must be viewable by link)   e.g. https://docs.google.com/spreadsheets/d/<ID>/edit
  * a local Excel file   (.xlsx, every sheet/tab is read)
  * a local CSV file, or a folder of CSV files (one per tab)

The STATE of every row is read from the state column of the source, so one run can hold
Karnataka today and Uttar Pradesh tomorrow (or both in one sheet).

Each run creates a NEW folder  outputs/run_<date>_<time>_<States>/ :
  district_wise_csv/<State>_<District>...csv   <- files to UPLOAD
  Bulk_upload_ALL.csv                          all upload rows in one file
  Bulk_upload_review.xlsx / .csv               rows that need a look (yellow) + names next to ids
  Bulk_upload_EXCLUDED_users.csv               users left out (bad / duplicate phone)
  sheet_tabs/                                  copy of the source as read

Spelling fixes and default values live in config/aliases.json.
"""
import csv, glob, re, sys, os, json, collections, shutil, datetime, difflib, urllib.request, urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
if len(sys.argv) < 2: sys.exit(__doc__)
SRC = sys.argv[1]
CFG = json.load(open(f"{HERE}/config/aliases.json", encoding="utf-8"))
DEFAULTS, PHONE_CODE = CFG["defaults"], CFG["phone_code"]
COLS = ["name","phone","phone_code","email","username","password","roles","professional_role","state","district","block","organisation"]

norm = lambda s: re.sub(r"[^a-z0-9]", "", re.sub(r"\(.*?\)", "", str(s).lower()))   # case/punctuation/(bracket)-insensitive
def alias_map(d): return {norm(k): v for k, v in d.items()}

# ---------------- 1. read the source into tab CSV files ----------------
STAMP = f"{datetime.datetime.now():%Y-%m-%d_%H-%M-%S}"
TMP = f"{HERE}/outputs/.tmp_{STAMP}"; TAB_DIR = f"{TMP}/sheet_tabs"; os.makedirs(TAB_DIR)
def fetch(url):
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=60).read()
def cell(v):
    if v is None: return ""
    if isinstance(v, float) and v.is_integer(): v = int(v)
    return str(v)
if os.path.isfile(SRC) and SRC.lower().endswith((".xlsx", ".xlsm")):
    from openpyxl import load_workbook
    for ws in load_workbook(SRC, data_only=True).worksheets:
        with open(f"{TAB_DIR}/tab_{re.sub(r'[^A-Za-z0-9_-]', '_', ws.title)}.csv", "w", newline="", encoding="utf-8") as fh:
            csv.writer(fh).writerows([[cell(c) for c in row] for row in ws.iter_rows(values_only=True)])
elif os.path.isdir(SRC):      # a folder of tab_*.csv files (e.g. sheet_tabs/ of an earlier run)
    for f in glob.glob(f"{SRC}/*.csv"): shutil.copy(f, TAB_DIR if os.path.basename(f).startswith("tab_") else f"{TAB_DIR}/tab_{os.path.basename(f)}")
elif os.path.isfile(SRC) and SRC.lower().endswith(".csv"):
    shutil.copy(SRC, f"{TAB_DIR}/tab_{re.sub(r'[^A-Za-z0-9_-]', '_', os.path.basename(SRC)[:-4])}.csv")
else:
    m = re.search(r"/d/([A-Za-z0-9_-]+)", SRC); sid = m.group(1) if m else SRC
    try:
        html = fetch(f"https://docs.google.com/spreadsheets/d/{sid}/htmlview").decode("utf-8", "ignore")
        gids = list(dict.fromkeys(re.findall(r'gid: "(\d+)"', html))) or ["0"]
        for g in gids:
            open(f"{TAB_DIR}/tab_{g}.csv", "wb").write(fetch(f"https://docs.google.com/spreadsheets/d/{sid}/export?format=csv&gid={g}"))
    except urllib.error.URLError as e:
        sys.exit(f"Cannot read the Google Sheet ({e}). Share it as 'anyone with the link can view', or pass an .xlsx/.csv file instead.")
print("tabs read:", len(glob.glob(f"{TAB_DIR}/tab_*.csv")))

# ---------------- 2. API data (run fetch_entities.py first to refresh) ----------------
api = list(csv.DictReader(open(f"{HERE}/state_district_block_externalId.csv", encoding="utf-8")))
STATE_ID = {}; DIST = {}; BLK = {}; BLK_NAME = {}
for x in api:
    STATE_ID[x["state"]] = x["state_externalId"]
    DIST[(x["state"], x["district"])] = x["district_externalId"]
    BLK[(x["state"], x["district"], x["block"])] = x["block_externalId"]
    BLK_NAME[x["block_externalId"]] = x["block"]
req = urllib.request.Request("https://authenticate.shikshagraha.api.shikshalokam.org/entity-management/v1/entities/entityListBasedOnEntityType?entityType=organisation",
    headers={"tenantid": "shikshagraha", "origin": "https://authenticate.shikshagraha.shikshalokam.org",
             "referer": "https://authenticate.shikshagraha.shikshalokam.org/", "User-Agent": "Mozilla/5.0"})
ORG = {o["name"].strip(): o["externalId"] for o in json.load(urllib.request.urlopen(req, timeout=60))["result"]}
ORG_NAME = {v: k for k, v in ORG.items()}

def resolve(text, api_names, alias, kind, extra=None):
    """-> (api_name or None, note). Alias wins, then case/punctuation-insensitive exact match. Never guesses."""
    t = text.strip()
    if not t: return None, f"{kind} not given"
    a = alias.get(norm(t))
    if a is not None:
        return (a, "") if a in api_names else (None, f"alias for {kind} '{t}' points to '{a}' which is not in the API")
    hits = [n for n in api_names if norm(n) == norm(t)]
    if len(hits) == 1: return hits[0], ""
    sug = difflib.get_close_matches(t, api_names, n=3, cutoff=0.6)
    return None, f"unknown {kind} '{t}'" + (f" (did you mean: {', '.join(sug)}?)" if sug else "") + " - add to config/aliases.json"

# ---------------- 3. parse every tab ----------------
def colmap(h):
    m = {}
    for i, c in enumerate(h):
        t = c.lower().strip()
        if re.match(r"^(full\s*)?name\b", t): m.setdefault("name", i)
        elif "phone" in t and "code" in t: m.setdefault("code", i)
        elif "phone" in t or "mobile" in t: m.setdefault("phone", i)
        elif "organi" in t: m.setdefault("org", i)
        elif "state" in t: m.setdefault("state", i)
        elif "district" in t: m.setdefault("district", i)
        elif "block" in t: m.setdefault("block", i)
    return m
def is_header(row):
    m = colmap(row); return "name" in m and "phone" in m and len(m) >= 4
at = lambda x, m, k: (x[m[k]].strip() if k in m and m[k] < len(x) else "")

rows, review = [], []
for f in sorted(glob.glob(f"{TAB_DIR}/tab_*.csv")):
    tab = os.path.basename(f)[4:-4]
    r = list(csv.reader(open(f, encoding="utf-8")))
    hdr = [i for i, x in enumerate(r) if is_header(x)]
    if not hdr: print(f"skipping tab {tab}: no header row (name/phone/state/district...)"); continue
    heads = " | ".join(c.strip().lower() for c in r[hdr[0]])
    if re.search(r"professional_role|\broles\b|password|username|review_comment|as given in sheet|sheet_sr_no|\(api name\)", heads):
        print(f"skipping tab {tab}: looks like one of OUR upload/review sheets (not a source sheet)"); continue
    two = len(hdr) >= 2          # Hindi section on top, English section below
    def with_block(m, header):      # a blank header cell right after 'District' is the Block column
        j = m.get("district", -9) + 1
        if "block" not in m and 0 < j < len(header) and not header[j].strip(): m["block"] = j
        return m
    em = with_block(colmap(r[hdr[-1]]), r[hdr[-1]]); end_e = len(r)
    hm = with_block(colmap(r[hdr[0]]), r[hdr[0]]) if two else {}
    hind = {}
    if two:
        for x in r[hdr[0]+1:hdr[1]]:
            if at(x, hm, "name"): hind[x[0].strip()] = x
    for x in r[hdr[-1]+1:end_e]:
        if not at(x, em, "name"): continue
        sr, name = x[0].strip(), at(x, em, "name")
        phone_raw, org, st_raw, dist, blk = (at(x, em, k) for k in ("phone", "org", "state", "district", "block"))
        notes = []
        p = re.sub(r"[\s,]", "", phone_raw)
        if re.fullmatch(r"91[6-9]\d{9}", p): phone = p[2:]; notes.append(f"phone '{phone_raw}': removed 91 prefix")
        elif re.fullmatch(r"[6-9]\d{9}", p): phone = p; (p != phone_raw) and notes.append(f"phone '{phone_raw}': removed spaces/commas")
        else: phone = ""; notes.append(f"phone '{phone_raw}': invalid phone, left blank")
        # state
        s_alias = alias_map(CFG["state_aliases"])
        state, n = resolve(st_raw, list(STATE_ID), s_alias, "state")
        if n: notes.append(n)
        sc = CFG["states"].get(state, {}) if state else {}
        dist_api = blk_api = None; state_id = STATE_ID.get(state, ""); dist_id = block_id = given_blk = ""
        if state:
            dnames = [d for (s, d) in DIST if s == state]
            dist_api, n = resolve(dist, dnames, alias_map(sc.get("districts", {})), "district")
            if n: notes.append(n)
            if dist_api:
                dist_id = DIST[(state, dist_api)]
                bnames = [b for (s, d, b) in BLK if s == state and d == dist_api]
                given_blk = blk; n_eng = ""
                if blk:
                    blk_api, n_eng = resolve(blk, bnames, alias_map(sc.get("blocks", {})), "block")
                    if n_eng: n_eng += f" in {dist_api}"
                if not blk_api and two:   # fall back to the Hindi row (same Sr. No AND same phone)
                    h = hind.get(sr); hn = ""
                    if f"{tab}:{sr}" in sc.get("no_hindi_pairing", []) or h is None or at(h, hm, "phone") != phone_raw:
                        hn = "Hindi row missing / a different person"
                    else:
                        hb = at(h, hm, "block")
                        if hb in sc.get("hindi_blocks", {}):
                            blk_api = sc["hindi_blocks"][hb]; given_blk = (blk + " | " if blk else "") + hb + " (Hindi row)"
                            if blk: notes.append(f"block '{blk}' not recognised, used Hindi row '{hb}' instead - check")
                        else: hn = f"unknown Hindi block '{hb}' - add to hindi_blocks in config/aliases.json"
                    if not blk_api: notes.append(n_eng or f"block not given and {hn}; add block")
                elif n_eng: notes.append(n_eng)
                elif not blk: notes.append("block not given; add block")
                if blk_api:
                    block_id = BLK.get((state, dist_api, blk_api), "")
                    if not block_id: notes.append(f"block '{blk_api}' not found in {dist_api}"); blk_api = None
        oa = alias_map(CFG["organisations"])
        org_api, n = resolve(org, list(ORG), oa, "organisation")
        if n: notes.append(n)
        rows.append(dict(zip(COLS, [name, phone, PHONE_CODE, "", "", DEFAULTS["password"], DEFAULTS["roles"], DEFAULTS["professional_role"],
                                     state_id, dist_id, block_id, ORG.get(org_api, "")])))
        review.append(dict(tab=tab, sr=sr, st=st_raw, org=org, dist=dist, blk=given_blk, notes=notes, state_api=state or "",
                           dist_api=dist_api or "", blk_api=BLK_NAME.get(block_id, ""), org_api=org_api or "", phone_raw=phone_raw))

cnt = collections.Counter(r["phone"] for r in rows if r["phone"])
for r, rv in zip(rows, review):
    if cnt.get(r["phone"], 0) > 1: rv["notes"].append(f"duplicate phone {r['phone']} appears {cnt[r['phone']]} times")
# not uploaded: missing/invalid/duplicate phone, or state/district/organisation not resolved (row would be wrong)
excluded = []
for r, rv in zip(rows, review):
    bad = (not r["phone"] or cnt.get(r["phone"], 0) > 1 or not r["state"] or not r["district"] or not r["organisation"])
    excluded.append(bad)
    if bad: rv["notes"].append("EXCLUDED from upload files until fixed")
up = [r for r, ex in zip(rows, excluded) if not ex]
if not rows: sys.exit("No user rows found in the source.")

# ---------------- 4. outputs ----------------
states_in = sorted({rv["state_api"] for rv in review if rv["state_api"]}) or ["unknown"]
OUT = f"{HERE}/outputs/run_{STAMP}_{'-'.join(s.replace(' ', '') for s in states_in)}"
shutil.move(TMP, OUT)
def write(path, header, data):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh); w.writerow(header); w.writerows(data)
L = lambda r: [r[c] for c in COLS]
write(f"{OUT}/Bulk_upload_ALL.csv", COLS, [L(r) for r in up])
write(f"{OUT}/Bulk_upload_review.csv", COLS + ["tab","sheet_sr_no","sheet_state","sheet_organisation","sheet_district","sheet_block","review_comment"],
      [L(r) + [rv["tab"], rv["sr"], rv["st"], rv["org"], rv["dist"], rv["blk"], "; ".join(rv["notes"])] for r, rv in zip(rows, review) if rv["notes"]])
write(f"{OUT}/Bulk_upload_EXCLUDED_users.csv", ["name","phone_in_sheet","sheet_state","sheet_organisation","sheet_district","sheet_block","tab","sheet_sr_no","reason"],
      [[r["name"], rv["phone_raw"], rv["st"], rv["org"], rv["dist"], rv["blk"], rv["tab"], rv["sr"], "; ".join(n for n in rv["notes"] if not n.startswith("EXCLUDED"))]
       for r, rv, ex in zip(rows, review, excluded) if ex])
sname = {v: k for k, v in STATE_ID.items()}; dname = {v: k for (s, k), v in DIST.items()}
out = f"{OUT}/district_wise_csv"; os.makedirs(out)
by = collections.defaultdict(list)
for r in up: by[(r["state"], r["district"])].append(r)
for (s, d), rs in by.items():
    fn = re.sub(r"[^A-Za-z0-9]+", "_", f"{sname[s]}_{dname[d]}").strip("_")
    write(f"{out}/Bulk_upload_{fn}_{d}.csv", COLS, [L(r) for r in rs])

from openpyxl import Workbook
from openpyxl.styles import PatternFill, Font
from openpyxl.comments import Comment
XCOLS = COLS + ["state (as given in sheet)", "district (as given in sheet)", "block (as given in sheet)", "state (API name)",
                "district (API name)", "block (API name)", "organisation (as given in sheet)", "organisation (API name)", "review_comment"]
wb = Workbook(); ws = wb.active; ws.title = "Bulk_upload_review"; ws.append(XCOLS)
yellow = PatternFill("solid", fgColor="FFFF00")
for r, rv in zip(rows, review):
    ws.append(L(r) + [rv["st"], rv["dist"], rv["blk"], rv["state_api"], rv["dist_api"], rv["blk_api"], rv["org"], rv["org_api"], "; ".join(rv["notes"])])
    for c in (2, 9, 10, 11, 12): ws.cell(ws.max_row, c).number_format = "@"
    if rv["notes"]:
        for c in ws[ws.max_row]: c.fill = yellow
        ws.cell(ws.max_row, 1).comment = Comment("; ".join(rv["notes"]), "review")
for c in ws[1]: c.font = Font(bold=True)
for i, w in enumerate([18,13,10,8,8,14,9,14,7,9,9,12,14,22,22,14,22,22,32,28,70], 1): ws.column_dimensions[ws.cell(1, i).column_letter].width = w
ws.freeze_panes = "B2"; wb.save(f"{OUT}/Bulk_upload_review.xlsx")
print(f"states {states_in} | upload rows {len(up)} (excluded {sum(excluded)}) | source rows {len(rows)} | rows to review {sum(1 for rv in review if rv['notes'])} | district files {len(by)}")

# ---------------- 5. self-check: the run FAILS loudly if anything is wrong ----------------
ids_ok = {(x["state_externalId"], x["district_externalId"], x["block_externalId"]) for x in api}
sd_ok = {(a, b) for a, b, _ in ids_ok}; org_ids = set(ORG.values())
problems, seen, total = [], set(), 0
for f in sorted(glob.glob(f"{out}/*.csv")):
    for i, x in enumerate(csv.DictReader(open(f, encoding="utf-8")), 2):
        total += 1; w = f"{os.path.basename(f)} line {i} ({x['name']})"
        if list(x.keys()) != COLS: problems.append(f"{w}: wrong columns")
        if not x["name"].strip(): problems.append(f"{w}: empty name")
        if not re.fullmatch(r"[6-9]\d{9}", x["phone"]): problems.append(f"{w}: bad phone {x['phone']!r}")
        if x["phone"] in seen: problems.append(f"{w}: duplicate phone {x['phone']}")
        seen.add(x["phone"])
        if x["phone_code"] != PHONE_CODE: problems.append(f"{w}: phone_code {x['phone_code']!r}")
        if (x["password"], x["roles"], x["professional_role"]) != tuple(DEFAULTS[k] for k in ("password", "roles", "professional_role")):
            problems.append(f"{w}: password/roles/professional_role not default")
        if x["organisation"] not in org_ids: problems.append(f"{w}: organisation {x['organisation']!r} not in API")
        if x["block"]:
            if (x["state"], x["district"], x["block"]) not in ids_ok: problems.append(f"{w}: state/district/block ids do not belong together")
        elif (x["state"], x["district"]) not in sd_ok: problems.append(f"{w}: state/district not in API")
if total != len(up): problems.append(f"row count mismatch: district files {total} vs expected {len(up)}")
if problems:
    print("SELF-CHECK FAILED:"); [print(" -", p) for p in problems]; sys.exit(1)
if not up: print("WARNING: 0 rows are in the upload files - every row needs a fix, see Bulk_upload_review.xlsx")
print(f"SELF-CHECK PASSED: {total} rows, valid ids, unique valid phones, defaults correct")
print("Output folder:", OUT)
