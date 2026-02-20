/* 04_validate_cross_book.sql
   Purpose: validate:
   (A) Source asset has a retirement record in UK book
   (B) Destination asset exists in US book (lookup by asset_number)

   Inputs:
   :p_src_asset_id
   :p_src_book_type_code
   :p_dst_asset_number
   :p_dst_book_type_code
*/

-- A) Source retirement history
SELECT r.retirement_id,
       r.asset_id,
       r.book_type_code,
       r.date_retired,
       r.cost_retired,
       r.proceeds_of_sale,
       r.gain_loss_amount,
       r.transaction_header_id_in
FROM   fa_retirements r
WHERE  r.asset_id = :p_src_asset_id
AND    r.book_type_code = :p_src_book_type_code
ORDER  BY r.retirement_id DESC
FETCH FIRST 10 ROWS ONLY;

-- B) Destination asset created (lookup by asset_number and book)
SELECT a.asset_id,
       a.asset_number,
       a.description,
       a.asset_category_id,
       fb.book_type_code,
       fb.cost,
       fb.date_placed_in_service,
       fb.date_ineffective,
       fb.transaction_header_id_in,
       fb.transaction_header_id_out
FROM   fa_additions_b a
JOIN   fa_books fb
       ON fb.asset_id = a.asset_id
WHERE  a.asset_number = :p_dst_asset_number
AND    fb.book_type_code = :p_dst_book_type_code
ORDER  BY fb.transaction_header_id_in DESC;
