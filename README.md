# FA Cross-Book Demo Pack (UK -> US) — JWT Bearer Auth

## What this does
A demo-friendly "cross book transfer" implemented as:
1) Retire the SOURCE asset in the UK book (full cost)
2) Add a NEW asset in the US book (same cost), with a generated asset number

Why:
- The REST transaction `transferAsset` moves distributions within a single book.
- For cross-ledger/book moves, the operational pattern is usually **retire + add**, with an audit link.

## Authentication
This pack uses **JWT/OAuth access token**:
- `Authorization: Bearer <token>`

## Files
- `fa_cross_book_transfer_demo.py`
- `demo_cross_book_uk_to_us.json`
- `.env.template`
- `.vscode/launch.json`
- SQL helpers:
  - `01_pick_source_asset_uk.sql`
  - `02_us_category_pool.sql`
  - `03_us_destination_pool.sql`
  - `04_validate_cross_book.sql`

## Setup
1) Copy `.env.template` to `.env` and fill:
   - `FUSION_BASE_URL`
   - `FUSION_API_VERSION`
   - `FUSION_BEARER_TOKEN` (or `FUSION_BEARER_TOKEN_FILE=token.txt`)
2) Run the SQL helpers to pick:
   - Source asset in UK book
   - Destination category + expense/location in US book
3) Update `demo_cross_book_uk_to_us.json`

## Run
- DRY RUN (prints payloads; still calls getAssetInformation read-only):
  `python fa_cross_book_transfer_demo.py --config demo_cross_book_uk_to_us.json --dry-run`

- EXECUTE:
  `python fa_cross_book_transfer_demo.py --config demo_cross_book_uk_to_us.json --execute`

## Notes / Common issues
- If retireAsset fails due to conventions/reason codes: align retirement reason/convention setup.
- If addAsset fails due to employee assignment: set `destination.assigned_to` to a valid employee id.
- If category_id differs between books: pick a valid US category using `02_us_category_pool.sql`.
- If CCID/location validation fails: pick from `03_us_destination_pool.sql`.
- If token expires: refresh the token and update `.env` (or the token file).
