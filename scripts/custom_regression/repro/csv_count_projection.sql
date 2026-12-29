-- Run in a fresh directory. COUNT(*) can omit the column that would fail validation.
COPY (SELECT i AS id, 'bad' AS n FROM range(10000) t(i)) TO 'many.csv' (HEADER);
SELECT count(*) FROM (SELECT * FROM read_csv('many.csv', columns={id:'INT',n:'INT'},
 auto_detect=false, header=true, store_rejects=true, rejects_limit=0,
 rejects_buffer_size=128, rejects_path='count.jsonl'));
CREATE TEMP TABLE accepted AS SELECT * FROM read_csv('many.csv', columns={id:'INT',n:'INT'},
 auto_detect=false, header=true, store_rejects=true, rejects_limit=0,
 rejects_buffer_size=128, rejects_path='full.jsonl');
SELECT count(*) FROM accepted;
