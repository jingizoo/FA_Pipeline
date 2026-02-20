/* 01_pick_source_asset_uk.sql
   Purpose: pick a simple SOURCE asset in UK book for cross-book demo.

   Criteria (tune as needed):
   - Active book row: fb.transaction_header_id_out IS NULL AND fb.date_ineffective IS NULL
   - Exactly 1 current distribution (clean demo)
   - Units = 1 (or adjust as desired)

   Output includes:
   - src_asset_id, asset_number, description
   - book_type_code
   - cost, date_placed_in_service
   - asset_category_id
   - src_distribution_id, units_assigned, expense_ccid, location_id, assigned_to
*/
WITH curr_books AS (
  SELECT fb.asset_id,
         fb.book_type_code,
         fb.cost,
         fb.date_placed_in_service
  FROM   fa_books fb
  WHERE  fb.transaction_header_id_out IS NULL
  AND    fb.date_ineffective          IS NULL
  AND    (:p_book_type_code IS NULL OR fb.book_type_code = :p_book_type_code)
),
curr_dists AS (
  SELECT dh.asset_id,
         dh.book_type_code,
         dh.distribution_id,
         dh.units_assigned,
         dh.code_combination_id  AS expense_ccid,
         dh.location_id          AS location_id,
         dh.assigned_to          AS assigned_to
  FROM   fa_distribution_history dh
  WHERE  dh.transaction_header_id_out IS NULL
  AND    dh.date_ineffective          IS NULL
  AND    dh.units_assigned            > 0
  AND    (:p_book_type_code IS NULL OR dh.book_type_code = :p_book_type_code)
)
SELECT a.asset_id,
       a.asset_number,
       a.description,
       cb.book_type_code,
       cb.cost,
       cb.date_placed_in_service,
       a.asset_category_id,
       cd.distribution_id      AS src_distribution_id,
       cd.units_assigned       AS src_units_assigned,
       NVL(cd.assigned_to, -1) AS src_assigned_to,
       cd.expense_ccid         AS src_expense_ccid,
       cd.location_id          AS src_location_id
FROM   fa_additions_b a
JOIN   curr_books cb
       ON cb.asset_id = a.asset_id
JOIN   curr_dists cd
       ON cd.asset_id       = a.asset_id
      AND cd.book_type_code = cb.book_type_code
WHERE  NVL(a.asset_type, 'CAPITALIZED') NOT IN ('CIP','GROUP')
AND    cd.units_assigned = 1
AND    (
         SELECT COUNT(*)
         FROM   curr_dists cd2
         WHERE  cd2.asset_id = a.asset_id
         AND    cd2.book_type_code = cb.book_type_code
       ) = 1
ORDER BY a.asset_number
FETCH FIRST 50 ROWS ONLY;
