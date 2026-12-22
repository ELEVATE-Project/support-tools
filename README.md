# Mitra user upload – bulk-upload CSVs for any state

Reads a source sheet (name, phone, organisation, state, district, block), looks every name up in the
Shiksha Graha API data and writes upload-ready CSVs with **externalIds**. The **state is read from each row**,
so Karnataka today, Uttar Pradesh tomorrow (or several states in one sheet) – no code change needed.

## Run it

```bash
cd /home/thippeswamy/Documents/Mitra_user_upload
pip install requests openpyxl                 # first time only
python3 build_bulk_upload.py <SOURCE>
```

`<SOURCE>` can be:
- a Google Sheet link or id (sheet must be viewable by anyone with the link), or
- an Excel file `.xlsx` (every sheet/tab is read), or
- a `.csv` file, or a folder of csv files.

Examples
```bash
python3 build_bulk_upload.py "https://docs.google.com/spreadsheets/d/<ID>/edit"
python3 build_bulk_upload.py ~/Downloads/karnataka_users.xlsx
```

## What you get – a NEW folder on every run

`outputs/run_<date>_<time>_<States>/`

| File | Use |
|---|---|
| `district_wise_csv/` | **Upload these.** One CSV per state+district: `Bulk_upload_<State>_<District>_<districtId>.csv` |
| `Bulk_upload_ALL.csv` | The same upload rows in one file |
| `Bulk_upload_review.xlsx` | Open this to check. Every source row, yellow = needs a look (hover the name for the reason). Sheet names and API names are shown next to the numeric ids. |
| `Bulk_upload_review.csv` | Only the rows that need a look, with `review_comment` |
| `Bulk_upload_EXCLUDED_users.csv` | Users NOT in the upload (see rules) – send to the sheet owner |
| `sheet_tabs/` | Copy of the source exactly as read |

At the end of every run the script re-checks every upload row (columns, valid ids that belong together, unique
10-digit phones, `+91`, defaults, organisation) and prints `SELF-CHECK PASSED`. If anything is wrong it lists the
problems and stops with an error.

## Output columns

`name, phone, phone_code, email, username, password, roles, professional_role, state, district, block, organisation`

- `state`, `district`, `block`, `organisation` = **externalIds** from the API (e.g. Bihar `10`, Karnataka `29`, `org06`).
- `phone_code` is always `+91`; `password`, `roles`, `professional_role` are fixed defaults; `email`, `username` blank.
  Change these in `config/aliases.json` (`defaults`, `phone_code`).

## Rules

- The source needs a header row with columns for name, phone, state, district (block and organisation as available).
  Columns are found by header words (`Name`, `Phone`, `Organization`, `State`, `District`, `Block`), in any order.
- Sheets with a Hindi section on top and an English section below (the Bihar format) are supported: **only the English
  section is used**. If its Block column is empty/missing, the block is taken from the Hindi row with the same
  Sr. No. **and the same phone**; otherwise it is left blank and flagged.
- Tabs that look like our own upload/review files (columns like `password`, `roles`, `review_comment`) are skipped.
- Names are matched ignoring case, spaces, punctuation and bracketed text. **Nothing is guessed**: if a name is not
  recognised the review file says `unknown block 'Badamy' (did you mean: Badami?)`, and you add it to the config.
- Phones are cleaned (removes `91` prefix, spaces, commas). A row is **left out of the upload files** (but kept in the
  review files) if: the phone is missing/invalid, the phone appears on more than one row, or the state, district
  or organisation could not be matched. Rows whose **block** is unknown are still uploaded with an empty block and flagged.
- Fix the problem in the source and re-run – the users then join the upload automatically.

## Fixing review comments

Edit `config/aliases.json` (sheet spelling → exact API name; names are in `state_district_block_externalId.csv`):

| Comment | Add to `config/aliases.json` |
|---|---|
| `unknown district 'X'` | `states → <State> → districts`: `"X": "<API district>"` |
| `unknown block 'X' in <district>` | `states → <State> → blocks`: `"X": "<API block>"` |
| `unknown Hindi block 'X'` | `states → <State> → hindi_blocks`: `"X": "<API block>"` |
| `unknown organisation 'X'` | `organisations`: `"X": "<API organisation name>"` |
| `unknown state 'X'` | `state_aliases`: `"X": "<API state name>"` |
| `block ... used Hindi row ... check` | the English spelling was not recognised; add it under `blocks` (then the Hindi fallback is not needed) |
| duplicate / invalid phone | fix the phone in the source |

`no_hindi_pairing` (per state) lists `"<tab>:<Sr. No>"` rows whose Hindi row is a different person.

## Files

| File | What |
|---|---|
| `build_bulk_upload.py` | **The script to run.** |
| `config/aliases.json` | Defaults and spelling fixes per state / organisation. |
| `fetch_entities.py` | Refreshes the API data for **all states** (Bihar, Karnataka, Odisha, Uttar Pradesh). Run it only if districts/blocks change; it writes `state_district_block_externalId.csv` and `state_district_block.csv`. |
| `state_district_block_externalId.csv` | Lookup used by the script (all states). |
| `outputs/` | One folder per run. Always use the newest one. |
