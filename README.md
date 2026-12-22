# Mitra user upload – how to create the bulk-upload CSVs

Takes user details (name, phone, state, district, block) from the Google Sheet and
the entity externalIds from the Shiksha Graha API, and produces upload-ready CSVs.

## Quick start (new users added to the sheet)

```bash
cd /home/thippeswamy/Documents/Mitra_user_upload
pip install requests openpyxl          # first time only
python3 build_bihar_bulk_upload.py     # builds everything
```

Then, in the new `outputs/run_.../` folder:
1. Open `Bulk_upload_bihar_review.xlsx`. Yellow rows need a check; hover the name cell for the reason.
2. Fix the cause (see "Fixing review rows" below), re-run step 1, repeat until the review list is acceptable.
3. Upload the files in that run's `district_wise_csv/` (one CSV per district).

## Where the output goes

Every run creates a **new folder** `outputs/run_<date>_<time>/` containing everything (upload CSVs, review files and a copy of the downloaded sheet tabs). Old runs are never overwritten. Upload from the latest folder's `district_wise_csv/`. At the end of each run the script checks every upload row (columns, valid ids that belong together, unique 10-digit phones, `+91`, defaults, organisation) and prints `SELF-CHECK PASSED`; if anything is wrong it prints the problems and stops with an error.

## Files

| File | What it is |
|---|---|
| `build_bihar_bulk_upload.py` | **The one to run.** Downloads all sheet tabs, maps names to externalIds, writes all outputs. |
| `fetch_entities.py` | Refreshes the API data (state → district → block). Run only if the API entities changed or you work with a new state. Writes `state_district_block.csv` and `state_district_block_externalId.csv`. |
| `state_district_block_externalId.csv` | Lookup used by the build script. |
| `state_district_block.csv` | Same, plus the internal `_id` values. |
| `outputs/run_*/Bulk_upload_bihar.csv` | Output: all rows in one file. |
| `outputs/run_*/Bulk_upload_bihar_review.xlsx` / `.csv` | Output: rows to review (highlighted / listed with a `review_comment`). |
| `outputs/run_*/district_wise_csv/` | Output: **upload these.** `Bulk_upload_<District>_<districtExternalId>.csv`. |
| `outputs/run_*/sheet_tabs/` | Copy of the sheet tabs downloaded for that run. |

## Output format

`name, phone, phone_code, email, username, password, roles, professional_role, state, district, block, organisation`

- `organisation` holds the organisation externalId (e.g. `org06`), fetched live from the API on every run. Sheet spellings are matched through `ORG_ALIAS` in the script.
- `state`, `district`, `block` hold **externalIds** (e.g. Bihar `10`, Muzaffarpur `1014`, block `101414`).
- Fixed values on every row: `password=Password@123`, `roles=mentee`, `professional_role=womenLeader`
  (change `DEFAULTS` at the top of the script).
- `email` and `username` are left blank.
- `phone_code` is always `+91`.

## Rules the script follows

- Each sheet tab has a Hindi section on top and an English section below. **Only the English section is used.**
- Tabs are found automatically. The sheet must be viewable by anyone with the link. For another sheet:
  `python3 build_bihar_bulk_upload.py <SHEET_ID>`
- Phones are cleaned: `91` prefix, spaces and commas removed. Anything that is still not a 10-digit mobile number is left blank and flagged.
- Rows with a blank/invalid phone, or a phone that appears on more than one row, are **left out of the upload files** (`Bulk_upload_bihar.csv`, `district_wise_csv/`). They are still listed in the review files with `EXCLUDED from upload files until fixed`. Fix the phone in the sheet and re-run to include them.
- If a tab's English section has no Block column (Muzaffarpur tab), the block is read from the Hindi row with the same Sr. No **and** the same phone number. If they differ, the block is left blank and flagged.

## Fixing review rows

Comment in the review file → what to do:

| Comment | Fix |
|---|---|
| `unknown district '<x>'` | Add `"<x>": "<API district name>"` to `DIST_ALIAS` in the script. Find the API name in `state_district_block_externalId.csv`. |
| `unknown block '<x>' in <district>` | Add `"<x>": "<API block name>"` to `BLK_ALIAS`. |
| `unknown Hindi block '<x>'` | Add `"<x>": "<API block name>"` to `HI_BLK`. |
| `block unknown - Hindi row missing...` | Get the block from the sheet owner, then type its externalId into the CSV (or fix the sheet and re-run). |
| `unknown organisation '<x>'` | Add `"<x lower-case, no punctuation>": "<API organisation name>"` to `ORG_ALIAS`. |
| `invalid phone` | Correct the phone in the sheet (or in the CSV) and re-run. |
| `duplicate phone` | Decide whether it is the same person (remove one row in the sheet) or a wrong number (correct it). Both rows stay excluded until the duplicate is gone. |

Always edit the **sheet** (or the alias tables) and re-run rather than hand-editing the CSVs, because the outputs are regenerated on every run.

## Notes

- Currently Bihar only (`state == "Bihar"` filter in the script). For another state, change that filter and the alias tables.
- The API calls need no login, only the `tenantid: shikshagraha` header (already set in `fetch_entities.py`).
