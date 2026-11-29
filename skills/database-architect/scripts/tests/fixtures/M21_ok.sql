\copy t from stdin
1	DROP TABLE victim;
2	UPDATE z SET a = 1;
\.
SELECT 1 \gset
SELECT 2;
