-- R141/G17-Q: preserve per-delivery history while allowing live session reuse.
-- SQLx wraps every statement and the migration ledger insert in one transaction.
-- Do not disable foreign keys or normalize any existing business/classification row.
CREATE TEMP TABLE r141_binding_upgrade_guard (ok INTEGER NOT NULL CHECK (ok=1));
INSERT INTO r141_binding_upgrade_guard SELECT foreign_keys FROM pragma_foreign_keys;
INSERT INTO r141_binding_upgrade_guard SELECT count(*)=1 FROM sqlite_schema
WHERE type='table' AND name='session_owner_bindings' AND sql='CREATE TABLE session_owner_bindings (
    binding_id TEXT PRIMARY KEY NOT NULL,
    task_id TEXT NOT NULL REFERENCES tasks(task_id),
    delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id),
    attempt INTEGER NOT NULL CHECK (attempt >= 1),
    session_id_digest TEXT NOT NULL CHECK (length(session_id_digest) = 64),
    endpoint_id TEXT NOT NULL REFERENCES agents(endpoint_id),
    conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id),
    cwd_digest TEXT NOT NULL CHECK (length(cwd_digest) = 64),
    backend_id TEXT NOT NULL,
    runtime_instance TEXT NOT NULL REFERENCES runtime_instances(instance_token),
    runtime_generation INTEGER NOT NULL CHECK (runtime_generation >= 1),
    resource_key TEXT NOT NULL,
    owner_fence INTEGER NOT NULL CHECK (owner_fence >= 1),
    child_pid INTEGER NOT NULL CHECK (child_pid > 0),
    child_starttime INTEGER NOT NULL CHECK (child_starttime >= 0),
    executable_fingerprint TEXT NOT NULL,
    boot_id TEXT NOT NULL,
    domain_device INTEGER NOT NULL CHECK (domain_device >= 0),
    domain_inode INTEGER NOT NULL CHECK (domain_inode >= 0),
    binding_revision INTEGER NOT NULL CHECK (binding_revision >= 1),
    state TEXT NOT NULL CHECK (state IN (''bound'',''unknown'',''reaped'')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (task_id, delivery_id, attempt),
    UNIQUE (session_id_digest, endpoint_id, runtime_generation)
) STRICT';
INSERT INTO r141_binding_upgrade_guard SELECT count(*)=1 FROM sqlite_schema
WHERE type='index' AND name='session_owner_bindings_runtime' AND sql='CREATE INDEX session_owner_bindings_runtime ON session_owner_bindings(runtime_instance, runtime_generation, state)';
INSERT INTO r141_binding_upgrade_guard SELECT count(*)=0 FROM sqlite_schema
WHERE type='index' AND tbl_name='session_owner_bindings'
AND name NOT IN ('session_owner_bindings_runtime','sqlite_autoindex_session_owner_bindings_1',
'sqlite_autoindex_session_owner_bindings_2','sqlite_autoindex_session_owner_bindings_3');
INSERT INTO r141_binding_upgrade_guard SELECT count(*)=0 FROM sqlite_schema
WHERE type IN ('trigger','view') AND instr(lower(sql),'session_owner_bindings')>0;
INSERT INTO r141_binding_upgrade_guard SELECT count(*)=0
FROM sqlite_schema s, pragma_foreign_key_list(s.name) f
WHERE s.type='table' AND f."table"='session_owner_bindings';
CREATE TABLE session_owner_bindings_v28 (
    binding_id TEXT PRIMARY KEY NOT NULL,
    task_id TEXT NOT NULL REFERENCES tasks(task_id),
    delivery_id TEXT NOT NULL REFERENCES deliveries(delivery_id),
    attempt INTEGER NOT NULL CHECK (attempt >= 1),
    session_id_digest TEXT NOT NULL CHECK (length(session_id_digest) = 64),
    endpoint_id TEXT NOT NULL REFERENCES agents(endpoint_id),
    conversation_id TEXT NOT NULL REFERENCES conversations(conversation_id),
    cwd_digest TEXT NOT NULL CHECK (length(cwd_digest) = 64),
    backend_id TEXT NOT NULL,
    runtime_instance TEXT NOT NULL REFERENCES runtime_instances(instance_token),
    runtime_generation INTEGER NOT NULL CHECK (runtime_generation >= 1),
    resource_key TEXT NOT NULL,
    owner_fence INTEGER NOT NULL CHECK (owner_fence >= 1),
    child_pid INTEGER NOT NULL CHECK (child_pid > 0),
    child_starttime INTEGER NOT NULL CHECK (child_starttime >= 0),
    executable_fingerprint TEXT NOT NULL,
    boot_id TEXT NOT NULL,
    domain_device INTEGER NOT NULL CHECK (domain_device >= 0),
    domain_inode INTEGER NOT NULL CHECK (domain_inode >= 0),
    binding_revision INTEGER NOT NULL CHECK (binding_revision >= 1),
    state TEXT NOT NULL CHECK (state IN ('bound','unknown','reaped')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (task_id, delivery_id, attempt)
) STRICT;
INSERT INTO session_owner_bindings_v28 (binding_id,task_id,delivery_id,attempt,session_id_digest,endpoint_id,conversation_id,cwd_digest,backend_id,runtime_instance,runtime_generation,resource_key,owner_fence,child_pid,child_starttime,executable_fingerprint,boot_id,domain_device,domain_inode,binding_revision,state,created_at,updated_at)
SELECT binding_id,task_id,delivery_id,attempt,session_id_digest,endpoint_id,conversation_id,cwd_digest,backend_id,runtime_instance,runtime_generation,resource_key,owner_fence,child_pid,child_starttime,executable_fingerprint,boot_id,domain_device,domain_inode,binding_revision,state,created_at,updated_at FROM session_owner_bindings;
INSERT INTO r141_binding_upgrade_guard SELECT
(SELECT count(*) FROM session_owner_bindings)=(SELECT count(*) FROM session_owner_bindings_v28);
INSERT INTO r141_binding_upgrade_guard SELECT NOT EXISTS (
SELECT * FROM session_owner_bindings EXCEPT SELECT * FROM session_owner_bindings_v28);
INSERT INTO r141_binding_upgrade_guard SELECT NOT EXISTS (
SELECT * FROM session_owner_bindings_v28 EXCEPT SELECT * FROM session_owner_bindings);
DROP TABLE session_owner_bindings;
ALTER TABLE session_owner_bindings_v28 RENAME TO session_owner_bindings;
CREATE INDEX session_owner_bindings_runtime ON session_owner_bindings(runtime_instance, runtime_generation, state);
CREATE INDEX session_owner_bindings_session ON session_owner_bindings(endpoint_id, session_id_digest, runtime_instance, runtime_generation, binding_id);
INSERT INTO r141_binding_upgrade_guard SELECT count(*)=0 FROM pragma_foreign_key_check;
DROP TABLE r141_binding_upgrade_guard;
