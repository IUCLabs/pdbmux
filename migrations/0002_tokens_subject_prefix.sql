-- ListTokens filters on subject LIKE 'prefix%'; text_pattern_ops lets that
-- prefix match use an index whatever the database collation.
CREATE INDEX IF NOT EXISTS tokens_subject_pattern_idx ON tokens (subject text_pattern_ops);
