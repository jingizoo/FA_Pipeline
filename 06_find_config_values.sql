/* 06_find_config_values.sql
   ═══════════════════════════════════════════════════════════════════
   Find every value needed in demo_cross_book_uk_to_us.json.

   Run these against your Oracle Fusion instance (BI / OTBI / SQL).
   Each query maps to a specific config field.

   Bind variables:
     :p_src_book   e.g. 'UK CORP BOOK'
     :p_dst_book   e.g. 'US CORP BOOK'
*/


-- ═══════════════════════════════════════════════════════════════════
-- 1) FA BOOK → LEDGER → LEGAL ENTITY mapping
--    Gives you:
--      source.ledger_id, source.ledger_name, source.legal_entity_name
--      destination.ledger_id, destination.ledger_name, destination.legal_entity_name
--
--    config fields: source.ledger_id, source.ledger_name,
--                   source.legal_entity_name,
--                   destination.ledger_id, destination.ledger_name,
--                   destination.legal_entity_name
-- ═══════════════════════════════════════════════════════════════════
SELECT fbc.book_type_code,
       gl.ledger_id,
       gl.name                   AS ledger_name,
       gl.currency_code          AS ledger_currency,
       xle.legal_entity_id,
       xle.name                  AS legal_entity_name
FROM   fa_book_controls      fbc
JOIN   gl_ledgers             gl
       ON gl.ledger_id = fbc.set_of_books_id
LEFT JOIN xle_entity_profiles xle
       ON xle.legal_entity_id = gl.legal_entity_id
WHERE  fbc.book_type_code IN (:p_src_book, :p_dst_book)
ORDER  BY fbc.book_type_code;


-- ═══════════════════════════════════════════════════════════════════
-- 2) OPEN GL PERIODS
--    Gives you:  accounting.gl_period, accounting.accounting_date
--
--    config fields: accounting.gl_period, accounting.accounting_date
-- ═══════════════════════════════════════════════════════════════════
SELECT gps.ledger_id,
       gl.name                   AS ledger_name,
       gps.period_name,
       gps.start_date,
       gps.end_date,
       gps.closing_status        -- O = Open, C = Closed, F = Future, N = Never
FROM   gl_period_statuses gps
JOIN   gl_ledgers         gl
       ON gl.ledger_id = gps.ledger_id
WHERE  gps.closing_status  = 'O'
AND    gps.application_id  = 101    -- General Ledger
AND    gl.ledger_id IN (
         SELECT fbc.set_of_books_id
         FROM   fa_book_controls fbc
         WHERE  fbc.book_type_code IN (:p_src_book, :p_dst_book)
       )
ORDER  BY gl.name, gps.start_date;


-- ═══════════════════════════════════════════════════════════════════
-- 3) SOURCE ASSET to retire
--    Gives you:  source.asset_id  (and cost for source.cost_retired)
--
--    config field: source.asset_id
--    (same as 01_pick_source_asset_uk.sql — simplified version)
-- ═══════════════════════════════════════════════════════════════════
SELECT a.asset_id,
       a.asset_number,
       a.description,
       fb.book_type_code,
       fb.cost,
       fb.date_placed_in_service,
       a.asset_category_id
FROM   fa_additions_b a
JOIN   fa_books fb
       ON fb.asset_id = a.asset_id
WHERE  fb.book_type_code            = :p_src_book
AND    fb.transaction_header_id_out IS NULL
AND    fb.date_ineffective          IS NULL
AND    NVL(a.asset_type, 'CAPITALIZED') NOT IN ('CIP', 'GROUP')
ORDER  BY a.asset_number
FETCH  FIRST 20 ROWS ONLY;


-- ═══════════════════════════════════════════════════════════════════
-- 4) DESTINATION CATEGORY
--    Gives you:  destination.category_id
--
--    config field: destination.category_id
--    (same as 02_us_category_pool.sql)
-- ═══════════════════════════════════════════════════════════════════
SELECT fb.book_type_code,
       a.asset_category_id   AS category_id,
       fc.category_type,
       fc.description        AS category_description,
       COUNT(*)              AS asset_count
FROM   fa_books fb
JOIN   fa_additions_b a
       ON a.asset_id = fb.asset_id
JOIN   fa_categories_b fc
       ON fc.category_id = a.asset_category_id
WHERE  fb.book_type_code            = :p_dst_book
AND    fb.transaction_header_id_out IS NULL
AND    fb.date_ineffective          IS NULL
GROUP  BY fb.book_type_code, a.asset_category_id,
          fc.category_type, fc.description
ORDER  BY asset_count DESC
FETCH  FIRST 20 ROWS ONLY;


-- ═══════════════════════════════════════════════════════════════════
-- 5) DESTINATION EXPENSE CCID + LOCATION
--    Gives you:  destination.expense_ccid, destination.location_id
--
--    config fields: destination.expense_ccid, destination.location_id
--    (same as 03_us_destination_pool.sql)
-- ═══════════════════════════════════════════════════════════════════
SELECT dh.book_type_code,
       dh.code_combination_id AS expense_ccid,
       gcc.concatenated_segments AS account_string,
       dh.location_id,
       fl.description         AS location_description,
       COUNT(*)               AS dist_count
FROM   fa_distribution_history dh
LEFT JOIN gl_code_combinations_kfv gcc
       ON gcc.code_combination_id = dh.code_combination_id
LEFT JOIN fa_locations fl
       ON fl.location_id = dh.location_id
WHERE  dh.book_type_code            = :p_dst_book
AND    dh.transaction_header_id_out IS NULL
AND    dh.date_ineffective          IS NULL
AND    dh.units_assigned            > 0
GROUP  BY dh.book_type_code, dh.code_combination_id,
          gcc.concatenated_segments, dh.location_id, fl.description
ORDER  BY dist_count DESC
FETCH  FIRST 20 ROWS ONLY;


-- ═══════════════════════════════════════════════════════════════════
-- 6) INTERCOMPANY RECEIVABLE CCID  (initiator side — source LE)
--    For fbdi mode:  intercompany.initiator_dist_ccid
--
--    Look for accounts with "Intercompany Receivable" or matching
--    your IC account template (e.g. natural account = 13050).
--    Adjust the WHERE clause to match your chart of accounts.
--
--    config field: intercompany.initiator_dist_ccid
-- ═══════════════════════════════════════════════════════════════════
SELECT gcc.code_combination_id   AS ic_receivable_ccid,
       gcc.concatenated_segments AS account_string,
       gcc.enabled_flag,
       gcc.detail_posting_allowed_flag,
       gcc.chart_of_accounts_id
FROM   gl_code_combinations_kfv gcc
WHERE  gcc.enabled_flag = 'Y'
AND    gcc.detail_posting_allowed_flag = 'Y'
-- Adjust this filter to match your IC receivable natural account:
AND    (   LOWER(gcc.concatenated_segments) LIKE '%intercompany%receiv%'
        OR LOWER(gcc.concatenated_segments) LIKE '%13050%'  -- typical IC recv natural acct
       )
AND    gcc.chart_of_accounts_id IN (
         SELECT gl.chart_of_accounts_id
         FROM   gl_ledgers gl
         JOIN   fa_book_controls fbc ON fbc.set_of_books_id = gl.ledger_id
         WHERE  fbc.book_type_code = :p_src_book
       )
ORDER  BY gcc.concatenated_segments
FETCH  FIRST 20 ROWS ONLY;


-- ═══════════════════════════════════════════════════════════════════
-- 7) INTERCOMPANY PAYABLE CCID  (recipient side — destination LE)
--    For fbdi mode:  intercompany.recipient_dist_ccid
--
--    Look for accounts with "Intercompany Payable" or matching
--    your IC account template (e.g. natural account = 21050).
--
--    config field: intercompany.recipient_dist_ccid
-- ═══════════════════════════════════════════════════════════════════
SELECT gcc.code_combination_id   AS ic_payable_ccid,
       gcc.concatenated_segments AS account_string,
       gcc.enabled_flag,
       gcc.detail_posting_allowed_flag,
       gcc.chart_of_accounts_id
FROM   gl_code_combinations_kfv gcc
WHERE  gcc.enabled_flag = 'Y'
AND    gcc.detail_posting_allowed_flag = 'Y'
-- Adjust this filter to match your IC payable natural account:
AND    (   LOWER(gcc.concatenated_segments) LIKE '%intercompany%payab%'
        OR LOWER(gcc.concatenated_segments) LIKE '%21050%'  -- typical IC payable natural acct
       )
AND    gcc.chart_of_accounts_id IN (
         SELECT gl.chart_of_accounts_id
         FROM   gl_ledgers gl
         JOIN   fa_book_controls fbc ON fbc.set_of_books_id = gl.ledger_id
         WHERE  fbc.book_type_code = :p_dst_book
       )
ORDER  BY gcc.concatenated_segments
FETCH  FIRST 20 ROWS ONLY;


-- ═══════════════════════════════════════════════════════════════════
-- 8) INTERCOMPANY TRANSACTION TYPES
--    For fbdi mode:  intercompany.transaction_type_name
--
--    Lists available IC transaction types defined in FUN module.
--
--    config field: intercompany.transaction_type_name
-- ═══════════════════════════════════════════════════════════════════
SELECT ftt.trx_type_id,
       ftt.trx_type_code,
       ftt.trx_type_name,
       ftt.description,
       ftt.enabled_flag,
       ftt.start_date,
       ftt.end_date
FROM   fun_trx_types_vl ftt
WHERE  ftt.enabled_flag = 'Y'
AND    (ftt.end_date IS NULL OR ftt.end_date >= SYSDATE)
ORDER  BY ftt.trx_type_name;


-- ═══════════════════════════════════════════════════════════════════
-- 9) IC BALANCING RULES  (verify auto_balance setup)
--    For auto_balance mode: confirms rules exist so GL will
--    auto-generate IC lines during journal import.
--
--    If ALL of these return NO rows, auto_balance will NOT work —
--    you must either create rules or use fbdi mode.
--
--    Oracle Fusion stores IC balancing config in multiple places.
--    Try each query below until one returns data.
-- ═══════════════════════════════════════════════════════════════════

-- 9a) GL_INTERCOMPANY_ACCOUNTS  (most common table in Fusion Cloud)
SELECT gia.ledger_id,
       gl.name                       AS ledger_name,
       gia.je_source_name,
       gia.je_category_name,
       gia.intercompany_receivable_ccid,
       gcc_ar.concatenated_segments  AS ic_receivable_account,
       gia.intercompany_payable_ccid,
       gcc_ap.concatenated_segments  AS ic_payable_account,
       gia.creation_date
FROM   gl_intercompany_accounts gia
JOIN   gl_ledgers gl
       ON gl.ledger_id = gia.ledger_id
LEFT JOIN gl_code_combinations_kfv gcc_ar
       ON gcc_ar.code_combination_id = gia.intercompany_receivable_ccid
LEFT JOIN gl_code_combinations_kfv gcc_ap
       ON gcc_ap.code_combination_id = gia.intercompany_payable_ccid
WHERE  gia.ledger_id IN (
         SELECT fbc.set_of_books_id
         FROM   fa_book_controls fbc
         WHERE  fbc.book_type_code IN (:p_src_book, :p_dst_book)
       )
ORDER  BY gl.name, gia.je_source_name;

-- 9b) Check GL_LEDGER_CONFIG_DETAILS for IC balancing flag
SELECT glcd.configuration_id,
       glcd.object_type_code,
       glcd.setup_code,
       glcd.value               AS config_value,
       gl.ledger_id,
       gl.name                  AS ledger_name
FROM   gl_ledger_config_details glcd
JOIN   gl_ledger_configurations glc
       ON glc.configuration_id = glcd.configuration_id
JOIN   gl_ledgers gl
       ON gl.configuration_id = glc.configuration_id
WHERE  LOWER(glcd.setup_code) LIKE '%intercompany%'
AND    gl.ledger_id IN (
         SELECT fbc.set_of_books_id
         FROM   fa_book_controls fbc
         WHERE  fbc.book_type_code IN (:p_src_book, :p_dst_book)
       )
ORDER  BY gl.name;

-- 9c) Fallback: search ALL_TABLES for any IC-related table
SELECT table_name
FROM   all_tables
WHERE  LOWER(table_name) LIKE '%intercompany%'
   OR  LOWER(table_name) LIKE '%gl_ic_%'
ORDER  BY table_name;


-- ═══════════════════════════════════════════════════════════════════
-- 10) INTERCOMPANY ORGANIZATIONS  (for fbdi mode)
--     Lists the FUN intercompany organizations that have been
--     configured.  The legal_entity_name you put in config must
--     match one of these.
-- ═══════════════════════════════════════════════════════════════════
SELECT fio.intercompany_org_id,
       xle.legal_entity_id,
       xle.name                  AS legal_entity_name,
       fio.primary_flag,
       fio.enabled_flag
FROM   fun_intercompany_orgs fio
JOIN   xle_entity_profiles   xle
       ON xle.legal_entity_id = fio.legal_entity_id
WHERE  fio.enabled_flag = 'Y'
ORDER  BY xle.name;


-- ═══════════════════════════════════════════════════════════════════
-- 11) INTERCOMPANY AGREEMENTS  (for fbdi mode)
--     IC agreements must be ACTIVE between the two LEs before
--     FUN transactions can be created.
--
--     Oracle Fusion stores agreements in different tables depending
--     on version.  Try each query below.
-- ═══════════════════════════════════════════════════════════════════

-- 11a) FUN_INTERCO_AGREEMENTS (common in Fusion Cloud 23D+)
SELECT fia.interco_agreement_id,
       fia.agreement_number,
       fia.agreement_status,
       fia.from_le_id,
       xle_p.name                AS provider_le_name,
       fia.to_le_id,
       xle_r.name                AS receiver_le_name,
       fia.trx_type_id,
       fia.currency_code,
       fia.start_date_active,
       fia.end_date_active,
       fia.description
FROM   fun_interco_agreements fia
LEFT JOIN xle_entity_profiles xle_p
       ON xle_p.legal_entity_id = fia.from_le_id
LEFT JOIN xle_entity_profiles xle_r
       ON xle_r.legal_entity_id = fia.to_le_id
WHERE  fia.agreement_status = 'A'
AND    (fia.end_date_active IS NULL OR fia.end_date_active >= SYSDATE)
ORDER  BY xle_p.name, xle_r.name;

-- 11b) FUN_TRX_BATCHES — check if ANY IC transactions exist at all
--      (even without agreements, some orgs use direct batch entry)
SELECT ftb.batch_id,
       ftb.batch_number,
       ftb.status,
       ftb.description,
       ftb.gl_date,
       ftb.currency_code,
       ftb.from_le_name    AS initiator_le_name,
       ftb.to_le_name      AS recipient_le_name
FROM   fun_trx_batches ftb
ORDER  BY ftb.batch_id DESC
FETCH  FIRST 10 ROWS ONLY;

-- 11c) Fallback: search ALL_TABLES for agreement-related tables
SELECT table_name
FROM   all_tables
WHERE  LOWER(table_name) LIKE '%fun%agreement%'
   OR  LOWER(table_name) LIKE '%fun%interco%'
ORDER  BY table_name;

-- ═══════════════════════════════════════════════════════════════════
-- 11d) LEGAL ENTITY → BOOK mapping  (alternate approach)
--      Query 1 returned empty LEGAL_ENTITY_NAME because these
--      are multi-LE ledgers.  Find the LE through the balancing
--      segment or through HR business units.
-- ═══════════════════════════════════════════════════════════════════

-- Through GL_LEDGER_LE_BSV_SPECIFIC_V (LE-to-BSV assignment)
SELECT glv.ledger_id,
       gl.name            AS ledger_name,
       glv.legal_entity_id,
       xle.name           AS legal_entity_name,
       glv.bal_seg_value,
       glv.bal_seg_value_name
FROM   gl_ledger_le_bsv_specific_v glv
JOIN   gl_ledgers gl
       ON gl.ledger_id = glv.ledger_id
JOIN   xle_entity_profiles xle
       ON xle.legal_entity_id = glv.legal_entity_id
WHERE  glv.ledger_id IN (300000004777026, 300000004777020)
ORDER  BY gl.name, xle.name;

-- Through all legal entities (find which ones match your org)
SELECT xle.legal_entity_id,
       xle.name                  AS legal_entity_name,
       xle.legal_entity_identifier,
       xle.activity_code,
       xle.territory_code
FROM   xle_entity_profiles xle
WHERE  (   LOWER(xle.name) LIKE '%uk%'
        OR LOWER(xle.name) LIKE '%us%'
        OR LOWER(xle.name) LIKE '%united%'
        OR LOWER(xle.name) LIKE '%corp%'
       )
ORDER  BY xle.name;


-- ═══════════════════════════════════════════════════════════════════
-- 12) CURRENCY + EXCHANGE RATE TYPE
--     Confirms the currency code and available rate types.
--
--     config field: intercompany.currency_code
-- ═══════════════════════════════════════════════════════════════════
SELECT gl.ledger_id,
       gl.name              AS ledger_name,
       gl.currency_code     AS functional_currency,
       fbc.book_type_code
FROM   gl_ledgers gl
JOIN   fa_book_controls fbc
       ON fbc.set_of_books_id = gl.ledger_id
WHERE  fbc.book_type_code IN (:p_src_book, :p_dst_book)
ORDER  BY fbc.book_type_code;

-- Available exchange rate types:
SELECT conversion_type,
       user_conversion_type,
       description
FROM   gl_daily_conversion_types
ORDER  BY user_conversion_type;


-- ═══════════════════════════════════════════════════════════════════
-- 13) ASSIGNED_TO  (employee for FA distribution)
--     If your Fusion instance requires an employee on the asset
--     distribution, find a valid person_id here.
--
--     config field: destination.assigned_to
-- ═══════════════════════════════════════════════════════════════════
SELECT ppf.person_id,
       ppf.full_name,
       ppf.employee_number,
       ppf.effective_start_date,
       ppf.effective_end_date
FROM   per_all_people_f ppf
WHERE  ppf.current_employee_flag = 'Y'
AND    SYSDATE BETWEEN ppf.effective_start_date AND ppf.effective_end_date
ORDER  BY ppf.full_name
FETCH  FIRST 20 ROWS ONLY;
