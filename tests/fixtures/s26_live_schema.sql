PRAGMA foreign_keys=OFF;
CREATE TABLE schema_versions (
            version INTEGER PRIMARY KEY,
            applied_at TEXT NOT NULL
        );
CREATE TABLE file_state (
            path TEXT PRIMARY KEY,
            writer TEXT NOT NULL,
            size INTEGER NOT NULL,
            mtime_epoch REAL NOT NULL,
            line_count INTEGER NOT NULL,
            last_seen_at TEXT NOT NULL
        );
CREATE TABLE distilled_points (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            raw_turn_id INTEGER NOT NULL,
            subject TEXT NOT NULL,
            subtopic TEXT,
            point TEXT NOT NULL,
            point_type TEXT NOT NULL DEFAULT 'candidate',
            confidence REAL NOT NULL DEFAULT 0.5,
            evidence_snippet TEXT,
            verify_status TEXT NOT NULL DEFAULT 'pending',
            rag_indexed INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL, observation_count INTEGER NOT NULL DEFAULT 1, session_ids TEXT NOT NULL DEFAULT '[]', last_seen TEXT, tags TEXT NOT NULL DEFAULT '[]', mood TEXT NOT NULL DEFAULT 'neutral', priority INTEGER NOT NULL DEFAULT 1, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, assist_score REAL, suggested_subjects TEXT, "qwen_verify_status" TEXT CHECK(qwen_verify_status IS NULL OR qwen_verify_status IN ('semantic_verified','needs_review','rejected','quarantine')), "vector_eligible" INTEGER NOT NULL DEFAULT 0 CHECK(vector_eligible IN (0,1)), "verify_source" TEXT CHECK(verify_source IS NULL OR verify_source IN ('qwen_auto','agent_feedback_promote','agent_quarantine','human_override','legacy_heuristic','qsleep_repair')), "qwen_score" REAL, "qwen_scored_at" TEXT, "migration_batch_id" TEXT DEFAULT 'predevine_v0', "retrieval_hits" INTEGER NOT NULL DEFAULT 0, "last_retrieved_at" TEXT, "aliases" TEXT NOT NULL DEFAULT '[]', "retrieval_class" TEXT NOT NULL DEFAULT 'legacy', "point_subtype" TEXT NOT NULL DEFAULT '', "anchor_symbol" TEXT, "anchor_provenance" TEXT,
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
CREATE TABLE rag_chunks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            point_id INTEGER NOT NULL UNIQUE,
            raw_turn_id INTEGER NOT NULL,
            writer TEXT NOT NULL,
            session_id TEXT NOT NULL,
            project TEXT,
            subject TEXT NOT NULL,
            subtopic TEXT,
            chunk_text TEXT NOT NULL,
            tags_json TEXT NOT NULL,
            source_path TEXT NOT NULL,
            source_line_start INTEGER NOT NULL,
            source_line_end INTEGER NOT NULL,
            token_estimate INTEGER NOT NULL,
            created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, "aliases_json" TEXT NOT NULL DEFAULT '[]',
            FOREIGN KEY(point_id) REFERENCES distilled_points(id),
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
CREATE TABLE distill_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            raw_seen INTEGER NOT NULL DEFAULT 0,
            points_created INTEGER NOT NULL DEFAULT 0,
            chunks_indexed INTEGER NOT NULL DEFAULT 0,
            skipped INTEGER NOT NULL DEFAULT 0,
            mode TEXT NOT NULL
        , "error" TEXT);
CREATE TABLE vector_chunks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chunk_id INTEGER NOT NULL UNIQUE,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            model TEXT NOT NULL,
            dim INTEGER NOT NULL,
            vector_blob BLOB NOT NULL,
            text_sha256 TEXT NOT NULL,
            mood TEXT NOT NULL DEFAULT 'neutral',
            priority INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, model_version TEXT DEFAULT 'v1',
            FOREIGN KEY(chunk_id) REFERENCES rag_chunks(id),
            FOREIGN KEY(point_id) REFERENCES distilled_points(id),
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
CREATE TABLE memory_tags (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            tag TEXT NOT NULL,
            priority INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            UNIQUE(point_id, tag),
            FOREIGN KEY(point_id) REFERENCES distilled_points(id),
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
CREATE TABLE rule_bridge_index (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_path TEXT NOT NULL UNIQUE,
            scope TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            mtime_epoch REAL NOT NULL,
            size INTEGER NOT NULL,
            indexed_at TEXT NOT NULL
        );
CREATE TABLE filter_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL UNIQUE,
            action TEXT NOT NULL,
            actor TEXT,
            reason TEXT,
            query TEXT,
            match_json TEXT,
            affected_json TEXT,
            affected_count INTEGER DEFAULT 0,
            created_at TEXT NOT NULL,
            undone_at TEXT,
            undone_by TEXT
        );
CREATE TABLE memory_quality_scores (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    source_table TEXT NOT NULL DEFAULT 'raw_turns',
    source_row_id INTEGER NOT NULL,
    raw_turn_id INTEGER,
    issue_type TEXT NOT NULL,
    dimension TEXT NOT NULL,
    score REAL NOT NULL,
    confidence REAL NOT NULL,
    severity TEXT,
    suggested_action TEXT,
    evidence_excerpt TEXT,
    reason TEXT,
    apply_status TEXT NOT NULL DEFAULT 'shadow_only',
    scorer TEXT NOT NULL DEFAULT 'gemma4-night-audit-v1',
    imported_at TEXT NOT NULL,
    report_path TEXT NOT NULL,
    candidate_id TEXT, source_run_id TEXT, computed_at TEXT, score_weight REAL NOT NULL DEFAULT 0.5, quality_score REAL,
    UNIQUE(run_id, source_id, issue_type, dimension, candidate_id)
);
CREATE TABLE memory_quality_digests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    digest_id TEXT UNIQUE NOT NULL,
    window_label TEXT NOT NULL,
    created_at TEXT NOT NULL,
    run_count INTEGER NOT NULL DEFAULT 0,
    row_count INTEGER NOT NULL DEFAULT 0,
    dimension_counts_json TEXT NOT NULL DEFAULT '{}',
    avg_score_json TEXT NOT NULL DEFAULT '{}',
    avg_quality_json TEXT NOT NULL DEFAULT '{}',
    anomaly_flags_json TEXT NOT NULL DEFAULT '[]',
    source_run_ids_json TEXT NOT NULL DEFAULT '[]',
    summary_md TEXT NOT NULL DEFAULT ''
);
CREATE TABLE guardrail_candidates (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    candidate_id TEXT UNIQUE NOT NULL,
    source_digest_id TEXT NOT NULL,
    source_run_ids_json TEXT NOT NULL DEFAULT '[]',
    candidate_type TEXT NOT NULL,
    trigger_name TEXT NOT NULL,
    trigger_score REAL NOT NULL DEFAULT 0.0,
    trigger_threshold TEXT NOT NULL DEFAULT '',
    confidence REAL NOT NULL DEFAULT 0.0,
    severity TEXT NOT NULL DEFAULT 'low',
    proposed_action TEXT NOT NULL,
    action_payload_json TEXT NOT NULL DEFAULT '{}',
    evidence_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'pending',
    apply_status TEXT NOT NULL DEFAULT 'candidate_only',
    ttl_expires_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    dedup_hash TEXT UNIQUE NOT NULL
);
CREATE TABLE "raw_turns" (id INTEGER PRIMARY KEY AUTOINCREMENT,writer TEXT NOT NULL CHECK(writer IN ('claude','codex','A')),session_id TEXT NOT NULL, project TEXT, source_path TEXT NOT NULL,source_line_start INTEGER NOT NULL, source_line_end INTEGER NOT NULL,source_user_id TEXT, source_assistant_id TEXT, turn_index INTEGER NOT NULL,user_timestamp TEXT, assistant_timestamp TEXT, user_prompt TEXT NOT NULL,assistant_response TEXT NOT NULL, prompt_sha256 TEXT NOT NULL, response_sha256 TEXT NOT NULL,content_hash TEXT NOT NULL UNIQUE, redacted INTEGER NOT NULL DEFAULT 0,status TEXT NOT NULL DEFAULT 'captured', created_at TEXT NOT NULL,deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, zone TEXT DEFAULT 'Z3', source_type TEXT DEFAULT 'manual');
CREATE TABLE review_queue(queue_id TEXT PRIMARY KEY, cluster_id TEXT, candidate_type TEXT, payload_json TEXT, source_refs_json TEXT, status TEXT NOT NULL DEFAULT 'pending', ingested_at TEXT, decided_at TEXT, decided_by TEXT, applied_point_id INTEGER);
CREATE TABLE rerank_cache(query_sha256 TEXT NOT NULL,chunk_id INTEGER NOT NULL,rank INTEGER NOT NULL,created_at TEXT NOT NULL,PRIMARY KEY(query_sha256,chunk_id));
CREATE TABLE vector_chunks_backup_v1(
  id INT,
  chunk_id INT,
  point_id INT,
  raw_turn_id INT,
  model TEXT,
  dim INT,
  vector_blob,
  text_sha256 TEXT,
  mood TEXT,
  priority INT,
  created_at TEXT,
  deleted_at TEXT,
  deleted_by TEXT,
  deleted_reason TEXT
);
CREATE TABLE qwen_semantic_scores (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            distilled_point_id INTEGER NOT NULL,
            score REAL,
            verdict TEXT CHECK(verdict IS NULL OR verdict IN ('semantic_verified','needs_review','rejected','quarantine')),
            evidence_summary TEXT,
            scored_at TEXT,
            model_version TEXT,
            migration_batch_id TEXT DEFAULT 'predevine_v0',
            FOREIGN KEY(distilled_point_id) REFERENCES distilled_points(id)
        );
CREATE TABLE harness_evidence (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            phase TEXT NOT NULL,
            check_name TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('PASS','WARN','BLOCK','INFO')),
            severity TEXT CHECK(severity IS NULL OR severity IN ('P0','P1','P2','P3','INFO')),
            evidence_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            source TEXT,
            migration_batch_id TEXT DEFAULT 'devine_p0_foundation_v0'
        );
CREATE TABLE status_transition_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            entity_table TEXT NOT NULL,
            entity_id INTEGER NOT NULL,
            status_column TEXT NOT NULL,
            from_status TEXT,
            to_status TEXT,
            source TEXT,
            reason TEXT,
            created_at TEXT NOT NULL,
            migration_batch_id TEXT DEFAULT 'devine_p0_foundation_v0'
        );
CREATE TABLE vector_chunks_v2 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chunk_id INTEGER NOT NULL,
            point_id INTEGER NOT NULL,
            raw_turn_id INTEGER NOT NULL,
            model TEXT NOT NULL,
            dim INTEGER NOT NULL,
            vector_blob BLOB NOT NULL,
            text_sha256 TEXT NOT NULL,
            mood TEXT NOT NULL DEFAULT 'neutral',
            priority INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT,
            UNIQUE(chunk_id, model),
            FOREIGN KEY(chunk_id) REFERENCES rag_chunks(id),
            FOREIGN KEY(point_id) REFERENCES distilled_points(id),
            FOREIGN KEY(raw_turn_id) REFERENCES raw_turns(id)
        );
CREATE TABLE golden_queries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            query_text TEXT NOT NULL,
            expected_point_id INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            batch_id TEXT NOT NULL
        );
CREATE TABLE real_golden_queries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            query_text TEXT NOT NULL,
            expected_point_ids TEXT NOT NULL,
            qtype TEXT NOT NULL,
            source_point_id INTEGER NOT NULL,
            built_at TEXT NOT NULL,
            batch_id TEXT NOT NULL
        );
CREATE TABLE vector_chunks_semantic (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chunk_id INTEGER NOT NULL,
            point_id INTEGER,
            embedding BLOB NOT NULL,
            dim INTEGER NOT NULL,
            model_version TEXT,
            created_at TEXT NOT NULL, deleted_at TEXT, deleted_by TEXT, deleted_reason TEXT, "model" TEXT, "vector_blob" BLOB,
            UNIQUE(chunk_id, model_version)
        );
CREATE TABLE real_golden_queries_v2 (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        query_text TEXT NOT NULL,
        expected_point_ids TEXT NOT NULL,
        qtype TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
CREATE TABLE zones (
            name TEXT PRIMARY KEY,
            description TEXT,
            subzones_json TEXT NOT NULL DEFAULT '[]',
            auto_update INTEGER NOT NULL DEFAULT 0,
            rank INTEGER NOT NULL DEFAULT 9,
            created_at TEXT NOT NULL
        );
CREATE TABLE watched_folders (
            path TEXT PRIMARY KEY,
            db_path TEXT NOT NULL,
            zone TEXT NOT NULL,
            subzone TEXT,
            recursive INTEGER NOT NULL DEFAULT 1,
            auto_delete_after_hours INTEGER,
            added_at TEXT NOT NULL,
            last_scanned_at TEXT
        );
CREATE TABLE archive_v1_20260708(
  id INT,
  chunk_id INT,
  point_id INT,
  raw_turn_id INT,
  model TEXT,
  dim INT,
  vector_blob,
  text_sha256 TEXT,
  mood TEXT,
  priority INT,
  created_at TEXT,
  deleted_at TEXT,
  deleted_by TEXT,
  deleted_reason TEXT,
  model_version TEXT
);
CREATE TABLE archive_v2_20260708(
  id INT,
  chunk_id INT,
  point_id INT,
  raw_turn_id INT,
  model TEXT,
  dim INT,
  vector_blob,
  text_sha256 TEXT,
  mood TEXT,
  priority INT,
  created_at TEXT
);
CREATE TABLE query_feedback (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            distilled_point_id INTEGER NOT NULL,
            feedback_type TEXT NOT NULL,
            rating INTEGER,
            agent_session_id TEXT NOT NULL,
            query TEXT,
            note TEXT,
            created_at TEXT NOT NULL,
            FOREIGN KEY(distilled_point_id) REFERENCES distilled_points(id)
        );
CREATE TABLE retrieval_log(id INTEGER PRIMARY KEY AUTOINCREMENT, point_id INTEGER NOT NULL, query TEXT NOT NULL DEFAULT '', rank INTEGER NOT NULL DEFAULT 0, used INTEGER NOT NULL DEFAULT 0, ts TEXT NOT NULL);
CREATE TABLE model_registry(role TEXT PRIMARY KEY, model_id TEXT NOT NULL, model_version TEXT, dim INTEGER, build_time TEXT, recorded_at TEXT NOT NULL, notes TEXT);
CREATE TABLE d3_meta_ledger (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    dp_id        INTEGER NOT NULL,
    from_status  TEXT    NOT NULL,
    to_status    TEXT    NOT NULL,
    from_source  TEXT,
    to_source    TEXT,
    reason       TEXT    NOT NULL,
    applied_at   TEXT    NOT NULL,
    rolled_back_at TEXT
, protected_snapshot TEXT, snapshot_status TEXT);
CREATE TABLE _health_probe(id INTEGER);
CREATE TABLE source_signature(source_path TEXT NOT NULL, zone TEXT NOT NULL DEFAULT '', size INTEGER NOT NULL, mtime_epoch REAL NOT NULL, text_digest TEXT, recorded_at TEXT NOT NULL, PRIMARY KEY(source_path, zone));
CREATE TABLE semantic_snapshot_epoch (id INTEGER PRIMARY KEY CHECK(id=1), identity TEXT NOT NULL, revision INTEGER NOT NULL);
CREATE TABLE review_ingest_files (
    queue_dir TEXT NOT NULL,
    file_path TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,
    receipt_version INTEGER NOT NULL,
    record_count INTEGER NOT NULL,
    invalid_count INTEGER NOT NULL,
    invalid_samples_json TEXT NOT NULL,
    landed_at TEXT NOT NULL
, conflict_count INTEGER NOT NULL DEFAULT 0, conflict_samples_json TEXT NOT NULL DEFAULT '[]');
CREATE TABLE semantic_vector_revision (vector_id INTEGER PRIMARY KEY, revision INTEGER NOT NULL);
CREATE TABLE review_ingest_quarantine (
    file_path TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    record_index INTEGER NOT NULL,
    queue_id TEXT NOT NULL,
    incoming_record_json TEXT NOT NULL,
    existing_record_json TEXT NOT NULL,
    quarantined_at TEXT NOT NULL,
    PRIMARY KEY(file_path, fingerprint, record_index)
);
CREATE TABLE watcher_text_rotation (root TEXT NOT NULL, zone TEXT NOT NULL, state_json TEXT NOT NULL, PRIMARY KEY(root,zone));
CREATE TABLE ingest_pins(root TEXT NOT NULL, pin_commit TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'shadow', created_at TEXT NOT NULL, zone TEXT, proposed_by TEXT, approved_by TEXT, pinned_at TEXT, approved_at TEXT, promoted_at TEXT, prev_hash TEXT, PRIMARY KEY(root, pin_commit), CHECK(state IN ('active', 'shadow', 'retired')));
CREATE TABLE ingest_pin_batches(batch_id TEXT PRIMARY KEY, root TEXT NOT NULL, pin_commit TEXT, kind TEXT NOT NULL, created_at TEXT NOT NULL, parent_batch_id TEXT, note TEXT, started_at TEXT, ended_at TEXT, row_count INTEGER, raw_id_lo INTEGER, raw_id_hi INTEGER, shadow_raw_id_lo INTEGER, shadow_raw_id_hi INTEGER, attached_count INTEGER, converted_count INTEGER, retired_count INTEGER, adopted_count INTEGER, quarantine_cleared_count INTEGER, phase TEXT, discharged_at TEXT, CHECK(kind IN ('shadow', 'promote', 'rollback', 'retire')));
CREATE TABLE ingest_pin_exclusions(root TEXT NOT NULL, pin_commit TEXT NOT NULL, path_prefix TEXT NOT NULL, kind TEXT NOT NULL, created_at TEXT NOT NULL, reason TEXT, approved_by TEXT, PRIMARY KEY(root, pin_commit, path_prefix), CHECK(kind IN ('self-gen', 'staging-artifact', 'runtime-output', 'generated-log', 'other-approved')));
CREATE TABLE "zone_index"(id INTEGER PRIMARY KEY, raw_turn_id INTEGER NOT NULL, zone TEXT NOT NULL, subzone TEXT, ingested_at TEXT NOT NULL, batch_id TEXT, retired_by_batch TEXT, deleted_at TEXT);
CREATE TABLE ingest_root_stop(root_path TEXT PRIMARY KEY, stopped INTEGER, reason TEXT, updated_at TEXT);
CREATE TABLE watcher_folder_attempt(path TEXT PRIMARY KEY, attempted TEXT);
CREATE TABLE watcher_inventory_cursor (scope TEXT PRIMARY KEY, payload TEXT NOT NULL);
CREATE TABLE watcher_verified_digest (source_path TEXT, zone TEXT, digest TEXT NOT NULL, PRIMARY KEY(source_path,zone));
CREATE TABLE watcher_rotation_progress (root TEXT NOT NULL, zone TEXT NOT NULL, snapshot_hash TEXT NOT NULL, progress TEXT NOT NULL, PRIMARY KEY(root,zone));
CREATE VIRTUAL TABLE rag_chunks_fts USING fts5(
                chunk_text,
                subject,
                subtopic,
                tags,
                tokenize='unicode61 remove_diacritics 2'
            );
CREATE UNIQUE INDEX idx_distilled_points_unique
            ON distilled_points(raw_turn_id, point);
CREATE INDEX idx_rag_chunks_subject ON rag_chunks(subject);
CREATE INDEX idx_rag_chunks_project ON rag_chunks(project);
CREATE INDEX idx_vector_chunks_mood ON vector_chunks(mood);
CREATE INDEX idx_vector_chunks_model ON vector_chunks(model);
CREATE INDEX idx_rule_bridge_scope ON rule_bridge_index(scope);
CREATE INDEX idx_distilled_points_deleted_at ON distilled_points(deleted_at);
CREATE INDEX idx_rag_chunks_deleted_at ON rag_chunks(deleted_at);
CREATE INDEX idx_vector_chunks_deleted_at ON vector_chunks(deleted_at);
CREATE INDEX idx_filter_events_action ON filter_events(action);
CREATE INDEX idx_filter_events_created ON filter_events(created_at);
CREATE INDEX idx_mqs_run_id ON memory_quality_scores(run_id);
CREATE INDEX idx_mqs_source_row_id ON memory_quality_scores(source_row_id);
CREATE INDEX idx_mqs_dimension ON memory_quality_scores(dimension);
CREATE INDEX idx_mqs_issue_type ON memory_quality_scores(issue_type);
CREATE INDEX idx_guardrail_candidates_status ON guardrail_candidates(status, created_at);
CREATE INDEX idx_guardrail_candidates_digest ON guardrail_candidates(source_digest_id);
CREATE INDEX idx_guardrail_candidates_type ON guardrail_candidates(candidate_type);
CREATE INDEX idx_raw_turns_writer_session ON raw_turns(writer, session_id);
CREATE INDEX idx_raw_turns_status ON raw_turns(status);
CREATE INDEX "idx_raw_turns_deleted_at" ON "raw_turns"("deleted_at");
CREATE INDEX idx_rerank_cache_created ON rerank_cache(created_at);
CREATE INDEX idx_qwen_semantic_scores_point ON qwen_semantic_scores(distilled_point_id);
CREATE INDEX idx_qwen_semantic_scores_verdict ON qwen_semantic_scores(verdict);
CREATE UNIQUE INDEX idx_promotion_lock ON distilled_points(id) WHERE verify_source='agent_feedback_promote';
CREATE INDEX idx_harness_evidence_phase ON harness_evidence(phase, check_name, created_at);
CREATE INDEX idx_harness_evidence_status ON harness_evidence(status, created_at);
CREATE INDEX idx_status_transition_entity ON status_transition_log(entity_table, entity_id, created_at);
CREATE INDEX idx_status_transition_to_status ON status_transition_log(to_status, created_at);
CREATE INDEX idx_vector_chunks_v2_mood ON vector_chunks_v2(mood);
CREATE INDEX idx_vector_chunks_v2_model ON vector_chunks_v2(model);
CREATE INDEX idx_rgq_qtype ON real_golden_queries(qtype);
CREATE INDEX idx_vcs_chunk_model ON vector_chunks_semantic(chunk_id, model_version);
CREATE INDEX idx_watched_folders_zone ON watched_folders(zone);
CREATE INDEX idx_query_feedback_point ON query_feedback(distilled_point_id);
CREATE INDEX idx_query_feedback_type_time ON query_feedback(feedback_type, created_at);
CREATE INDEX idx_raw_turns_zone ON raw_turns(zone);
CREATE INDEX idx_rag_chunks_raw_turn_id ON rag_chunks(raw_turn_id);
CREATE INDEX idx_distilled_points_raw_turn ON distilled_points(raw_turn_id);
CREATE INDEX idx_rag_chunks_raw ON rag_chunks(raw_turn_id);
CREATE INDEX idx_vc2_raw ON vector_chunks_v2(raw_turn_id);
CREATE INDEX idx_rgq_batch ON real_golden_queries(batch_id, id);
CREATE INDEX idx_rgq_source ON real_golden_queries(source_point_id);
CREATE INDEX idx_rag_chunks_point_id ON rag_chunks(point_id);
CREATE INDEX idx_vector_chunks_chunk_id ON vector_chunks(chunk_id);
CREATE INDEX idx_vcs_live_model ON vector_chunks_semantic(model_version) WHERE deleted_at IS NULL;
CREATE INDEX idx_semantic_rag_raw ON rag_chunks(raw_turn_id);
CREATE INDEX idx_semantic_point ON vector_chunks_semantic(point_id);
CREATE INDEX idx_review_ingest_files_dir ON review_ingest_files(queue_dir);
CREATE INDEX idx_semantic_snapshot_meta ON vector_chunks_semantic(model_version,deleted_at,id,chunk_id,point_id);
CREATE INDEX idx_zone_index_raw ON zone_index(raw_turn_id);
CREATE INDEX idx_zone_index_zone_subzone ON zone_index(zone, subzone);
CREATE INDEX idx_zone_index_subzone ON zone_index(subzone);
CREATE UNIQUE INDEX idx_zone_index_live_unique ON zone_index(raw_turn_id, zone, COALESCE(subzone, '')) WHERE deleted_at IS NULL;
CREATE INDEX idx_zone_index_batch ON zone_index(batch_id);
CREATE INDEX idx_ingest_pins_root_state ON ingest_pins(root, state);
CREATE INDEX idx_ingest_pin_batches_root ON ingest_pin_batches(root, pin_commit, created_at);
CREATE INDEX idx_ingest_pin_exclusions_root ON ingest_pin_exclusions(root, pin_commit);
CREATE INDEX idx_distilled_points_live_created ON distilled_points ((COALESCE(deleted_at,'')), created_at);
CREATE INDEX idx_raw_file_live_source ON raw_turns(source_path, zone, turn_index, id)
    WHERE source_type='file' AND deleted_at IS NULL;
CREATE INDEX idx_raw_file_live_nocase ON raw_turns(source_path COLLATE NOCASE, COALESCE(zone,''), turn_index, id)
    WHERE source_type='file' AND deleted_at IS NULL;
CREATE TRIGGER semantic_epoch_raw_turns_insert AFTER INSERT ON raw_turns WHEN EXISTS(SELECT 1 FROM rag_chunks rc JOIN vector_chunks_semantic v ON v.chunk_id=rc.id WHERE rc.raw_turn_id=NEW.id) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_raw_turns_update AFTER UPDATE OF id, deleted_at ON raw_turns WHEN (OLD.id IS NOT NEW.id OR OLD.deleted_at IS NOT NEW.deleted_at) AND (EXISTS(SELECT 1 FROM rag_chunks rc JOIN vector_chunks_semantic v ON v.chunk_id=rc.id WHERE rc.raw_turn_id=OLD.id) OR EXISTS(SELECT 1 FROM rag_chunks rc JOIN vector_chunks_semantic v ON v.chunk_id=rc.id WHERE rc.raw_turn_id=NEW.id)) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_raw_turns_delete AFTER DELETE ON raw_turns WHEN EXISTS(SELECT 1 FROM rag_chunks rc JOIN vector_chunks_semantic v ON v.chunk_id=rc.id WHERE rc.raw_turn_id=OLD.id) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_distilled_points_insert AFTER INSERT ON distilled_points WHEN EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE point_id=NEW.id) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_distilled_points_update AFTER UPDATE OF id, deleted_at, verify_status, qwen_verify_status ON distilled_points WHEN (OLD.id IS NOT NEW.id OR OLD.deleted_at IS NOT NEW.deleted_at OR OLD.verify_status IS NOT NEW.verify_status OR OLD.qwen_verify_status IS NOT NEW.qwen_verify_status) AND (EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE point_id=OLD.id) OR EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE point_id=NEW.id)) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_distilled_points_delete AFTER DELETE ON distilled_points WHEN EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE point_id=OLD.id) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_rag_chunks_insert AFTER INSERT ON rag_chunks WHEN EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=NEW.id) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_rag_chunks_update AFTER UPDATE OF id, point_id, raw_turn_id, deleted_at ON rag_chunks WHEN (OLD.id IS NOT NEW.id OR OLD.point_id IS NOT NEW.point_id OR OLD.raw_turn_id IS NOT NEW.raw_turn_id OR OLD.deleted_at IS NOT NEW.deleted_at) AND (EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=OLD.id) OR EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=NEW.id)) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_rag_chunks_delete AFTER DELETE ON rag_chunks WHEN EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=OLD.id) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_vector_chunks_semantic_insert AFTER INSERT ON vector_chunks_semantic WHEN 1 BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_vector_chunks_semantic_update AFTER UPDATE OF id, chunk_id, point_id, embedding, model_version, deleted_at ON vector_chunks_semantic WHEN (OLD.id IS NOT NEW.id OR OLD.chunk_id IS NOT NEW.chunk_id OR OLD.point_id IS NOT NEW.point_id OR OLD.embedding IS NOT NEW.embedding OR OLD.model_version IS NOT NEW.model_version OR OLD.deleted_at IS NOT NEW.deleted_at) AND (1 OR 1) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_vector_chunks_semantic_delete AFTER DELETE ON vector_chunks_semantic WHEN 1 BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_raw_turns_conflict_insert BEFORE INSERT ON raw_turns WHEN EXISTS(SELECT 1 FROM raw_turns victim WHERE victim.content_hash=NEW.content_hash AND victim.id IS NOT NEW.id AND EXISTS(SELECT 1 FROM rag_chunks rc JOIN vector_chunks_semantic v ON v.chunk_id=rc.id WHERE rc.raw_turn_id=victim.id)) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_raw_turns_conflict_update BEFORE UPDATE OF content_hash ON raw_turns WHEN EXISTS(SELECT 1 FROM raw_turns victim WHERE victim.content_hash=NEW.content_hash AND victim.id IS NOT NEW.id AND EXISTS(SELECT 1 FROM rag_chunks rc JOIN vector_chunks_semantic v ON v.chunk_id=rc.id WHERE rc.raw_turn_id=victim.id)) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_distilled_points_conflict_insert BEFORE INSERT ON distilled_points WHEN EXISTS(SELECT 1 FROM distilled_points victim WHERE victim.raw_turn_id=NEW.raw_turn_id AND victim.point=NEW.point AND victim.id IS NOT NEW.id AND EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE point_id=victim.id)) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_distilled_points_conflict_update BEFORE UPDATE OF raw_turn_id, point ON distilled_points WHEN EXISTS(SELECT 1 FROM distilled_points victim WHERE victim.raw_turn_id=NEW.raw_turn_id AND victim.point=NEW.point AND victim.id IS NOT NEW.id AND EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE point_id=victim.id)) BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER semantic_epoch_rag_text_update AFTER UPDATE OF chunk_text ON rag_chunks WHEN OLD.chunk_text IS NOT NEW.chunk_text BEGIN UPDATE vector_chunks_semantic SET deleted_at=strftime('%Y-%m-%dT%H:%M:%fZ','now'), deleted_by='semantic_content', deleted_reason='chunk_text_changed' WHERE chunk_id=NEW.id AND deleted_at IS NULL; UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1 AND EXISTS(SELECT 1 FROM vector_chunks_semantic WHERE chunk_id=NEW.id); END;
CREATE TRIGGER semantic_epoch_vector_revision_delete AFTER DELETE ON vector_chunks_semantic BEGIN DELETE FROM semantic_vector_revision WHERE vector_id=OLD.id; END;
CREATE TRIGGER semantic_epoch_vector_revision_insert AFTER INSERT ON vector_chunks_semantic BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; UPDATE semantic_vector_revision SET revision=(SELECT revision FROM semantic_snapshot_epoch WHERE id=1) WHERE vector_id=NEW.id; INSERT INTO semantic_vector_revision(vector_id,revision) SELECT NEW.id,revision FROM semantic_snapshot_epoch WHERE id=1 AND NOT EXISTS(SELECT 1 FROM semantic_vector_revision WHERE vector_id=NEW.id); END;
CREATE TRIGGER semantic_epoch_vector_revision_update AFTER UPDATE OF id, chunk_id, point_id, embedding, model_version, deleted_at ON vector_chunks_semantic WHEN OLD.id IS NOT NEW.id OR OLD.chunk_id IS NOT NEW.chunk_id OR OLD.point_id IS NOT NEW.point_id OR OLD.embedding IS NOT NEW.embedding OR OLD.model_version IS NOT NEW.model_version OR OLD.deleted_at IS NOT NEW.deleted_at BEGIN UPDATE semantic_snapshot_epoch SET revision=revision+1 WHERE id=1; UPDATE semantic_vector_revision SET revision=(SELECT revision FROM semantic_snapshot_epoch WHERE id=1) WHERE vector_id=NEW.id; INSERT INTO semantic_vector_revision(vector_id,revision) SELECT NEW.id,revision FROM semantic_snapshot_epoch WHERE id=1 AND NOT EXISTS(SELECT 1 FROM semantic_vector_revision WHERE vector_id=NEW.id); END;
CREATE TRIGGER watcher_digest_insert AFTER INSERT ON raw_turns WHEN NEW.source_type='file' BEGIN DELETE FROM watcher_verified_digest WHERE source_path=NEW.source_path AND zone=coalesce(NEW.zone,''); END;
CREATE TRIGGER watcher_digest_update AFTER UPDATE OF user_prompt,turn_index,id,deleted_at,source_type,source_path,zone ON raw_turns WHEN OLD.source_type='file' OR NEW.source_type='file' BEGIN DELETE FROM watcher_verified_digest WHERE source_path=OLD.source_path AND zone=coalesce(OLD.zone,''); DELETE FROM watcher_verified_digest WHERE source_path=NEW.source_path AND zone=coalesce(NEW.zone,''); END;
CREATE TRIGGER watcher_digest_delete AFTER DELETE ON raw_turns WHEN OLD.source_type='file' AND OLD.deleted_at IS NULL BEGIN DELETE FROM watcher_verified_digest WHERE source_path=OLD.source_path AND zone=coalesce(OLD.zone,''); END;