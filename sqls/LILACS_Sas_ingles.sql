SELECT 'LILACS_Sas' AS dbase,
  b.`reference_ptr_id` AS `id`,
  b.`english_translated_title` AS `title`,
  c.`title_serial`,
  SUBSTRING(s.`publication_date_normalized`, 1, 4) AS publication_year,
  c.`volume_serial`,
  c.`issue_number`,
  IFNULL(b.`individual_author`, b.`corporate_author`) AS author,
  b.`pages`,
  a.`cooperative_center_code`,
  a.`literature_type`,
  a.`treatment_level`,
  a.`status`,
  b.`doi_number`,
  CASE
        WHEN a.`electronic_address` IS NULL THEN ''
        WHEN a.`electronic_address` = '[]' THEN ''
        ELSE a.`electronic_address`
  END AS electronic_address,
  CONCAT('https://fi-admin.bvsalud.org/bibliographic/edit-analytic/',
  b.`reference_ptr_id`) AS link_fiadmin
FROM `biblioref_reference` AS a
JOIN `biblioref_referenceanalytic` AS b
ON a.`id` = b.`reference_ptr_id`
JOIN `biblioref_referencesource` AS c
ON b.`source_id` = c.`reference_ptr_id`
INNER JOIN `biblioref_reference` AS s
ON c.`reference_ptr_id`  = s.`id`
WHERE a.`treatment_level` = 'as'
AND a.`literature_type` = 'S'
AND a.`status` IN (-3, 0, 1)
AND b.`english_translated_title` <> ''
AND CHAR_LENGTH(b.`english_translated_title`) > '3';
