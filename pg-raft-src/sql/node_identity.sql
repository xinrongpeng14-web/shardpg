-- Diagnostic/rebuildable projection only. A vote must NEVER be granted from
-- these rows: authorization requires the same identity transition from the
-- durably committed control RDL and a validated common genesis certificate.
CREATE TABLE IF NOT EXISTS partdist.raft_node_identity_meta (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    cluster_uuid uuid NOT NULL,
    genesis jsonb NOT NULL,
    last_index bigint NOT NULL DEFAULT 0 CHECK (last_index >= 0),
    last_term bigint NOT NULL DEFAULT 0 CHECK (last_term >= 0),
    CHECK ((last_index = 0) = (last_term = 0))
);
CREATE TABLE IF NOT EXISTS partdist.raft_node_identity_current (
    node_id integer PRIMARY KEY CHECK (node_id BETWEEN 1 AND 65534),
    cluster_uuid uuid NOT NULL,
    system_identifier numeric(20,0) NOT NULL CHECK (system_identifier BETWEEN 1 AND 18446744073709551615),
    incarnation uuid NOT NULL CHECK (incarnation <> '00000000-0000-0000-0000-000000000000'::uuid),
    state text NOT NULL CHECK (state IN ('staging','active','retired')),
    last_index bigint NOT NULL CHECK (last_index >= 0),
    last_term bigint NOT NULL CHECK (last_term >= 0),
    CHECK ((last_index = 0) = (last_term = 0))
);
CREATE TABLE IF NOT EXISTS partdist.raft_node_identity_used (
    incarnation uuid PRIMARY KEY,
    system_identifier numeric(20,0) NOT NULL UNIQUE,
    node_id integer NOT NULL,
    first_index bigint NOT NULL CHECK (first_index >= 0)
);
CREATE TABLE IF NOT EXISTS partdist.raft_node_identity_events (
    request_id uuid PRIMARY KEY,
    control_index bigint NOT NULL UNIQUE CHECK (control_index > 0),
    control_term bigint NOT NULL CHECK (control_term > 0),
    payload jsonb NOT NULL
);
REVOKE ALL ON partdist.raft_node_identity_meta, partdist.raft_node_identity_current,
              partdist.raft_node_identity_used, partdist.raft_node_identity_events FROM PUBLIC;

-- Invoker must derive p_nodes from a separately verified common certificate.
-- This function cannot verify that certificate or authorize a peer.
CREATE OR REPLACE FUNCTION partdist.raft_seed_node_identity_projection(p_cluster uuid, p_nodes jsonb)
RETURNS boolean LANGUAGE plpgsql AS $fn$
DECLARE
    item jsonb;
    node integer;
    sid numeric;
    incarnation_id uuid;
    previous integer := 0;
    ids text := '';
    existing partdist.raft_node_identity_meta%ROWTYPE;
BEGIN
    IF p_cluster IS NULL OR p_cluster::text <> partdist.pg_raft_cluster_uuid()
       OR jsonb_typeof(p_nodes) <> 'array' OR jsonb_array_length(p_nodes) NOT BETWEEN 1 AND 32 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid node-identity genesis projection';
    END IF;
    SELECT * INTO existing FROM partdist.raft_node_identity_meta WHERE singleton FOR UPDATE;
    IF FOUND THEN
        IF existing.cluster_uuid=p_cluster AND existing.genesis=p_nodes THEN RETURN true; END IF;
        RAISE EXCEPTION USING ERRCODE='23505', MESSAGE='conflicting node-identity genesis projection';
    END IF;
    INSERT INTO partdist.raft_node_identity_meta(singleton,cluster_uuid,genesis)
    VALUES(true,p_cluster,p_nodes);
    FOR item IN SELECT value FROM jsonb_array_elements(p_nodes) LOOP
        IF jsonb_typeof(item) <> 'object' OR (SELECT count(*) FROM jsonb_object_keys(item)) <> 3
           OR coalesce(item->>'node_id','') !~ '^[1-9][0-9]{0,4}$'
           OR coalesce(item->>'system_identifier','') !~ '^[1-9][0-9]{0,19}$' THEN
            RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid genesis node identity';
        END IF;
        node := (item->>'node_id')::integer;
        sid := (item->>'system_identifier')::numeric;
        incarnation_id := (item->>'incarnation')::uuid;
        IF node NOT BETWEEN 1 AND 65534 OR node <= previous OR sid > 18446744073709551615
           OR incarnation_id IS NULL OR incarnation_id='00000000-0000-0000-0000-000000000000'::uuid THEN
            RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid, duplicate or unordered genesis node identity';
        END IF;
        previous:=node; ids:=ids || CASE WHEN ids='' THEN '' ELSE ',' END || node::text;
        INSERT INTO partdist.raft_node_identity_used VALUES (incarnation_id,sid,node,0);
        INSERT INTO partdist.raft_node_identity_current(node_id,cluster_uuid,system_identifier,incarnation,state,last_index,last_term) VALUES (node,p_cluster,sid,incarnation_id,'active',0,0);
    END LOOP;
    IF ids <> partdist.pg_raft_bootstrap_voters() THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='genesis identities do not match immutable bootstrap voter IDs';
    END IF;
    RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.raft_seed_node_identity_projection(uuid,jsonb) FROM PUBLIC;

ALTER TABLE partdist.raft_node_identity_current ADD COLUMN IF NOT EXISTS hostname text;
ALTER TABLE partdist.raft_node_identity_current ADD COLUMN IF NOT EXISTS port integer;

-- Called only for committed OP_NODE_IDENTITY entries with exact RDL index and
-- term. Authorization and event ordering must be proved against the journal;
-- transactional visibility of this projection is never a quorum certificate.
CREATE OR REPLACE FUNCTION partdist.raft_apply_node_identity(p jsonb, p_index bigint, p_term bigint)
RETURNS boolean LANGUAGE plpgsql AS $fn$
DECLARE
    meta partdist.raft_node_identity_meta%ROWTYPE;
    current_node partdist.raft_node_identity_current%ROWTYPE;
    previous partdist.raft_node_identity_events%ROWTYPE;
    node integer;
    sid numeric;
    incarnation_id uuid;
    v_request_id uuid;
    cluster_id uuid;
    event_kind text;
    active_count integer;
BEGIN
    IF p IS NULL OR p_index IS NULL OR p_term IS NULL OR p_index<=0 OR p_term<=0 OR jsonb_typeof(p)<>'object'
       OR (SELECT count(*) FROM jsonb_object_keys(p))<>(CASE WHEN p->>'kind'='address' THEN 8 ELSE 6 END)
       OR coalesce(p->>'node_id','') !~ '^[1-9][0-9]{0,4}$'
       OR coalesce(p->>'system_identifier','') !~ '^[1-9][0-9]{0,19}$' THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid node-identity event';
    END IF;
    node:=(p->>'node_id')::integer;sid:=(p->>'system_identifier')::numeric;
    cluster_id:=(p->>'cluster_uuid')::uuid;incarnation_id:=(p->>'incarnation')::uuid;
    v_request_id:=(p->>'request_id')::uuid;event_kind:=p->>'kind';
    IF node NOT BETWEEN 1 AND 65534 OR sid>18446744073709551615 OR cluster_id IS NULL
       OR incarnation_id IS NULL OR v_request_id IS NULL
       OR incarnation_id='00000000-0000-0000-0000-000000000000'::uuid
       OR v_request_id='00000000-0000-0000-0000-000000000000'::uuid
       OR event_kind NOT IN ('stage','activate','retire','address') OR event_kind IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid node-identity event fields';
    END IF;
    SELECT * INTO meta FROM partdist.raft_node_identity_meta WHERE singleton FOR UPDATE;
    IF NOT FOUND OR meta.cluster_uuid<>cluster_id OR cluster_id::text<>partdist.pg_raft_cluster_uuid() THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='verified node-identity genesis projection is unavailable';
    END IF;
    SELECT * INTO previous FROM partdist.raft_node_identity_events e WHERE e.request_id=v_request_id;
    IF FOUND THEN
        IF previous.control_index=p_index AND previous.control_term=p_term AND previous.payload=p THEN RETURN true; END IF;
        RAISE EXCEPTION USING ERRCODE='23505', MESSAGE='node-identity request UUID was reused';
    END IF;
    IF p_index<=meta.last_index OR p_term<meta.last_term THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node-identity event is out of committed-log order';
    END IF;
    SELECT * INTO current_node FROM partdist.raft_node_identity_current WHERE node_id=node FOR UPDATE;
    IF event_kind='stage' THEN
        IF FOUND AND current_node.state<>'retired' THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node ID is not retired';
        END IF;
        SELECT count(*) INTO active_count FROM partdist.raft_node_identity_current WHERE state<>'retired';
        IF active_count>=32 THEN
            RAISE EXCEPTION USING ERRCODE='54000', MESSAGE='node identity capacity exhausted';
        END IF;
        INSERT INTO partdist.raft_node_identity_used VALUES (incarnation_id,sid,node,p_index);
        INSERT INTO partdist.raft_node_identity_current(node_id,cluster_uuid,system_identifier,incarnation,state,last_index,last_term) VALUES (node,cluster_id,sid,incarnation_id,'staging',p_index,p_term)
        ON CONFLICT (node_id) DO UPDATE SET cluster_uuid=EXCLUDED.cluster_uuid,
            system_identifier=EXCLUDED.system_identifier,incarnation=EXCLUDED.incarnation,
            state=EXCLUDED.state,last_index=EXCLUDED.last_index,last_term=EXCLUDED.last_term,
            hostname=NULL,port=NULL;
    ELSIF event_kind='address' THEN
        IF NOT FOUND OR (current_node.state<>'staging' AND NOT
               (current_node.state='active' AND current_node.last_index=0 AND current_node.last_term=0))
           OR current_node.cluster_uuid<>cluster_id
           OR current_node.system_identifier<>sid OR current_node.incarnation<>incarnation_id
           OR current_node.hostname IS NOT NULL OR current_node.port IS NOT NULL
           OR coalesce(p->>'hostname','') !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
           OR coalesce(p->>'port','') !~ '^[1-9][0-9]{0,4}$'
           OR (p->>'port')::integer>65535 THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node address does not match an unaddressed staged or initial genesis identity';
        END IF;
        IF EXISTS (SELECT 1 FROM partdist.raft_node_identity_current n
                   WHERE n.hostname=p->>'hostname' AND n.port=(p->>'port')::integer) THEN
            RAISE EXCEPTION USING ERRCODE='23505', MESSAGE='node endpoint is already reserved';
        END IF;
        UPDATE partdist.raft_node_identity_current
        SET hostname=p->>'hostname',port=(p->>'port')::integer,last_index=p_index,last_term=p_term
        WHERE node_id=node;
    ELSE
        IF NOT FOUND OR current_node.cluster_uuid<>cluster_id OR current_node.system_identifier<>sid
           OR current_node.incarnation<>incarnation_id OR current_node.state='retired'
           OR (event_kind='activate' AND current_node.state<>'staging') THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node-identity transition does not match the current incarnation';
        END IF;
        UPDATE partdist.raft_node_identity_current SET state=CASE WHEN event_kind='activate' THEN 'active' ELSE 'retired' END,
            last_index=p_index,last_term=p_term WHERE node_id=node;
    END IF;
    INSERT INTO partdist.raft_node_identity_events VALUES(v_request_id,p_index,p_term,p);
    UPDATE partdist.raft_node_identity_meta SET last_index=p_index,last_term=p_term WHERE singleton;
    RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.raft_apply_node_identity(jsonb,bigint,bigint) FROM PUBLIC;
