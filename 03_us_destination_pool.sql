/* 03_us_destination_pool.sql
   Purpose: pick a DESTINATION (expense_ccid, location_id) combination that is already used in the US book.

   This avoids guessing values that fail validation.
*/
SELECT dh.book_type_code,
       dh.code_combination_id AS expense_ccid,
       dh.location_id         AS location_id,
       COUNT(*)               AS how_many_distributions_use_it
FROM   fa_distribution_history dh
WHERE  dh.transaction_header_id_out IS NULL
AND    dh.date_ineffective          IS NULL
AND    dh.units_assigned            > 0
AND    dh.book_type_code            = :p_us_book_type_code
GROUP  BY dh.book_type_code, dh.code_combination_id, dh.location_id
ORDER  BY how_many_distributions_use_it DESC
FETCH FIRST 100 ROWS ONLY;
