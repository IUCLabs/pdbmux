-- tokens_subject_pattern_idx serves both equality and prefix lookups on
-- subject, so the plain btree from 0001 only costs writes.
DROP INDEX IF EXISTS tokens_subject_idx;
