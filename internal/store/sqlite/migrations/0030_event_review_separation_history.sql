-- A retired separation keeps its snapshot keys after either event is merged away.
CREATE TABLE event_review_separations_new (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  endpoint_a_kind TEXT NOT NULL,
  endpoint_a_key TEXT NOT NULL,
  endpoint_a_event_id INTEGER REFERENCES events(id) ON DELETE SET NULL ON UPDATE CASCADE,
  endpoint_a_evidence_id INTEGER REFERENCES event_review_evidence(id) ON DELETE SET NULL ON UPDATE CASCADE,
  endpoint_a_identity_key_id INTEGER REFERENCES event_review_identity_keys(id) ON DELETE SET NULL ON UPDATE CASCADE,
  endpoint_a_canonical_event_id INTEGER REFERENCES events(id) ON DELETE SET NULL ON UPDATE CASCADE,
  endpoint_b_kind TEXT NOT NULL,
  endpoint_b_key TEXT NOT NULL,
  endpoint_b_event_id INTEGER REFERENCES events(id) ON DELETE SET NULL ON UPDATE CASCADE,
  endpoint_b_evidence_id INTEGER REFERENCES event_review_evidence(id) ON DELETE SET NULL ON UPDATE CASCADE,
  endpoint_b_identity_key_id INTEGER REFERENCES event_review_identity_keys(id) ON DELETE SET NULL ON UPDATE CASCADE,
  endpoint_b_canonical_event_id INTEGER REFERENCES events(id) ON DELETE SET NULL ON UPDATE CASCADE,
  active INTEGER NOT NULL DEFAULT 1,
  reason TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  CHECK(endpoint_a_kind IN ('event', 'evidence', 'identity_key')),
  CHECK(endpoint_b_kind IN ('event', 'evidence', 'identity_key')),
  CHECK(TRIM(endpoint_a_key) = endpoint_a_key AND TRIM(endpoint_a_key) <> ''),
  CHECK(TRIM(endpoint_b_key) = endpoint_b_key AND TRIM(endpoint_b_key) <> ''),
  CHECK(endpoint_a_key < endpoint_b_key),
  CHECK(active IN (0, 1)),
  CHECK(
    (endpoint_a_kind = 'event' AND endpoint_a_evidence_id IS NULL AND endpoint_a_identity_key_id IS NULL AND (
      (endpoint_a_event_id IS NOT NULL AND endpoint_a_key = 'event:' || endpoint_a_event_id)
      OR (active = 0 AND endpoint_a_event_id IS NULL AND endpoint_a_key = 'event:' || CAST(SUBSTR(endpoint_a_key, 7) AS INTEGER)
          AND CAST(SUBSTR(endpoint_a_key, 7) AS INTEGER) > 0)
    ))
    OR
    (endpoint_a_kind = 'evidence' AND endpoint_a_event_id IS NULL AND endpoint_a_evidence_id IS NOT NULL AND endpoint_a_identity_key_id IS NULL AND endpoint_a_key LIKE 'evidence:%')
    OR
    (endpoint_a_kind = 'identity_key' AND endpoint_a_event_id IS NULL AND endpoint_a_evidence_id IS NULL AND endpoint_a_identity_key_id IS NOT NULL AND endpoint_a_key LIKE 'identity:%')
  ),
  CHECK(
    (endpoint_b_kind = 'event' AND endpoint_b_evidence_id IS NULL AND endpoint_b_identity_key_id IS NULL AND (
      (endpoint_b_event_id IS NOT NULL AND endpoint_b_key = 'event:' || endpoint_b_event_id)
      OR (active = 0 AND endpoint_b_event_id IS NULL AND endpoint_b_key = 'event:' || CAST(SUBSTR(endpoint_b_key, 7) AS INTEGER)
          AND CAST(SUBSTR(endpoint_b_key, 7) AS INTEGER) > 0)
    ))
    OR
    (endpoint_b_kind = 'evidence' AND endpoint_b_event_id IS NULL AND endpoint_b_evidence_id IS NOT NULL AND endpoint_b_identity_key_id IS NULL AND endpoint_b_key LIKE 'evidence:%')
    OR
    (endpoint_b_kind = 'identity_key' AND endpoint_b_event_id IS NULL AND endpoint_b_evidence_id IS NULL AND endpoint_b_identity_key_id IS NOT NULL AND endpoint_b_key LIKE 'identity:%')
  )
);

INSERT INTO event_review_separations_new SELECT * FROM event_review_separations;

-- Never reuse an ID referenced by a resolution snapshot.
UPDATE sqlite_sequence SET seq = MAX(seq, COALESCE(
  (SELECT seq FROM sqlite_sequence WHERE name = 'event_review_separations'), 0
)) WHERE name = 'event_review_separations_new';

DROP TABLE event_review_separations;
ALTER TABLE event_review_separations_new RENAME TO event_review_separations;

CREATE UNIQUE INDEX IF NOT EXISTS idx_event_review_separations_active_pair
ON event_review_separations(endpoint_a_key, endpoint_b_key)
WHERE active = 1;

CREATE INDEX IF NOT EXISTS idx_event_review_separations_endpoint_a
ON event_review_separations(endpoint_a_key, active, id);

CREATE INDEX IF NOT EXISTS idx_event_review_separations_endpoint_b
ON event_review_separations(endpoint_b_key, active, id);

CREATE TRIGGER IF NOT EXISTS event_review_separations_validate_endpoint_keys_insert
BEFORE INSERT ON event_review_separations
BEGIN
  SELECT RAISE(ABORT, 'event review separation endpoint_a_key must match referenced evidence fingerprint')
  WHERE NEW.endpoint_a_kind = 'evidence'
    AND NEW.endpoint_a_evidence_id IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM event_review_evidence e
      WHERE e.id = NEW.endpoint_a_evidence_id
        AND NEW.endpoint_a_key <> 'evidence:' || e.evidence_fingerprint
    );
  SELECT RAISE(ABORT, 'event review separation endpoint_b_key must match referenced evidence fingerprint')
  WHERE NEW.endpoint_b_kind = 'evidence'
    AND NEW.endpoint_b_evidence_id IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM event_review_evidence e
      WHERE e.id = NEW.endpoint_b_evidence_id
        AND NEW.endpoint_b_key <> 'evidence:' || e.evidence_fingerprint
    );
  SELECT RAISE(ABORT, 'event review separation endpoint_a_key must match referenced identity hash')
  WHERE NEW.endpoint_a_kind = 'identity_key'
    AND NEW.endpoint_a_identity_key_id IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM event_review_identity_keys i
      WHERE i.id = NEW.endpoint_a_identity_key_id
        AND NEW.endpoint_a_key <> 'identity:' || i.identity_key_hash
    );
  SELECT RAISE(ABORT, 'event review separation endpoint_b_key must match referenced identity hash')
  WHERE NEW.endpoint_b_kind = 'identity_key'
    AND NEW.endpoint_b_identity_key_id IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM event_review_identity_keys i
      WHERE i.id = NEW.endpoint_b_identity_key_id
        AND NEW.endpoint_b_key <> 'identity:' || i.identity_key_hash
    );
END;

CREATE TRIGGER IF NOT EXISTS event_review_separations_validate_endpoint_keys_update
BEFORE UPDATE ON event_review_separations
BEGIN
  SELECT RAISE(ABORT, 'event review separation endpoint_a_key must match referenced evidence fingerprint')
  WHERE NEW.endpoint_a_kind = 'evidence'
    AND NEW.endpoint_a_evidence_id IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM event_review_evidence e
      WHERE e.id = NEW.endpoint_a_evidence_id
        AND NEW.endpoint_a_key <> 'evidence:' || e.evidence_fingerprint
    );
  SELECT RAISE(ABORT, 'event review separation endpoint_b_key must match referenced evidence fingerprint')
  WHERE NEW.endpoint_b_kind = 'evidence'
    AND NEW.endpoint_b_evidence_id IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM event_review_evidence e
      WHERE e.id = NEW.endpoint_b_evidence_id
        AND NEW.endpoint_b_key <> 'evidence:' || e.evidence_fingerprint
    );
  SELECT RAISE(ABORT, 'event review separation endpoint_a_key must match referenced identity hash')
  WHERE NEW.endpoint_a_kind = 'identity_key'
    AND NEW.endpoint_a_identity_key_id IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM event_review_identity_keys i
      WHERE i.id = NEW.endpoint_a_identity_key_id
        AND NEW.endpoint_a_key <> 'identity:' || i.identity_key_hash
    );
  SELECT RAISE(ABORT, 'event review separation endpoint_b_key must match referenced identity hash')
  WHERE NEW.endpoint_b_kind = 'identity_key'
    AND NEW.endpoint_b_identity_key_id IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM event_review_identity_keys i
      WHERE i.id = NEW.endpoint_b_identity_key_id
        AND NEW.endpoint_b_key <> 'identity:' || i.identity_key_hash
    );
END;
