UPDATE {namespace}_SERVE.ACTIVE_PUBLICATION
SET publication_id = %s, manifest_hash = %s
WHERE dataset_name = 'market' AND EQUAL_NULL(publication_id, %s)
