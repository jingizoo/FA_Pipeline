/* 02_us_category_pool.sql
   Purpose: pick a DESTINATION category_id that is known to be used in the US book.

   You need a valid category id for addAsset in the destination book.
*/
SELECT fb.book_type_code,
       a.asset_category_id AS category_id,
       COUNT(*)            AS asset_cnt
FROM   fa_books fb
JOIN   fa_additions_b a
       ON a.asset_id = fb.asset_id
WHERE  fb.transaction_header_id_out IS NULL
AND    fb.date_ineffective          IS NULL
AND    fb.book_type_code            = :p_us_book_type_code
GROUP  BY fb.book_type_code, a.asset_category_id
ORDER  BY asset_cnt DESC
FETCH FIRST 50 ROWS ONLY;
