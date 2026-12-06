"""Exercise the installed participant-repair SQL with a private PostgreSQL server.

The coordinator decision and physical receipt are fixtures. The endpoint binding,
role/transaction checks, idempotence and public recovery wrapper are production SQL.
"""
import os
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
unit = (root / "sql/repair_branch_terminal.sql").read_text()
install = (root / "sql/pg_partdist--1.0.sql").read_text()
start = unit.index("CREATE OR REPLACE FUNCTION partdist.repair_branch_terminal_checked(")
end = unit.index("CREATE OR REPLACE FUNCTION partdist.moved_branch_terminal_rpc(", start)
body = unit[start:end]
assert body in install
bindir = Path(os.environ.get("PG_BINDIR") or
              subprocess.check_output(["pg_config", "--bindir"], text=True).strip())
with tempfile.TemporaryDirectory(prefix="moved-branch-identity-") as tmp:
    data = Path(tmp) / "data"
    subprocess.run([bindir / "initdb", "-A", "trust", "--no-locale", "-D", data],
                   check=True, stdout=subprocess.DEVNULL)
    with (data / "postgresql.conf").open("a") as conf:
        conf.write(f"\nlisten_addresses=''\nunix_socket_directories='{tmp}'\n")
    ctl = [bindir / "pg_ctl", "-D", data, "-w"]
    subprocess.run(ctl + ["-l", Path(tmp) / "server.log", "start"],
                   check=True, stdout=subprocess.DEVNULL)
    psql = [bindir / "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", tmp, "-d", "postgres"]
    def sql(text):
        return subprocess.check_output(psql, input=text, text=True).strip()
    try:
        sql("""
          CREATE SCHEMA partdist;
          CREATE TABLE partdist.shard_identity(local_oid oid,global_shard_id bigint);
          INSERT INTO partdist.shard_identity VALUES (7000,102009);
          CREATE TABLE partdist.state(leader bool, ready bool, proof bool, appends int);
          INSERT INTO partdist.state VALUES(true,true,true,0);
          CREATE FUNCTION partdist.pg_raft_node_identity_status() RETURNS jsonb LANGUAGE sql AS $$
            SELECT '{"state":"active","cluster_uuid":"a","incarnation":"b","system_identifier":"c","node_id":3}'::jsonb $$;
          CREATE FUNCTION partdist.pg_raft_membership_status(bigint) RETURNS jsonb LANGUAGE sql AS $$
            SELECT jsonb_build_object('role',CASE WHEN leader THEN 'leader' ELSE 'follower' END,'phase','stable') FROM partdist.state $$;
          CREATE FUNCTION partdist.pg_raft_group_service_ready(bigint) RETURNS boolean LANGUAGE sql AS $$ SELECT ready FROM partdist.state $$;
          CREATE FUNCTION partdist.dtx_assert_standalone_recovery(bigint) RETURNS void LANGUAGE plpgsql AS $$BEGIN RETURN;END$$;
          CREATE FUNCTION partdist.confirm_existing_parwal(oid) RETURNS void LANGUAGE plpgsql AS $$BEGIN RETURN;END$$;
          CREATE FUNCTION partdist.prepared_branch_decision(oid,bigint,bigint)
          RETURNS TABLE(transport_gxid bigint,dtxid bigint,coord_gsid bigint,verdict int,commit_ts bigint)
          LANGUAGE sql AS $$ SELECT 999::bigint,4141::bigint,102008::bigint,1,200002::bigint FROM partdist.state
              WHERE $1=7000::oid AND $2=77 AND $3=100 AND proof $$;
          CREATE FUNCTION partdist.native_branch_verdict_verified(oid,bigint,bigint,bigint,int,bigint)
          RETURNS boolean LANGUAGE sql AS $$SELECT appends>0 FROM partdist.state$$;
          CREATE FUNCTION partdist.shard_verdict_apply(oid,bigint,bigint,boolean,bigint)
          RETURNS boolean LANGUAGE sql AS $$UPDATE partdist.state SET appends=appends+1
            RETURNING $1=7000::oid AND $2=77 AND $3=999 AND $4 AND $5=200002$$;
        """ + body)
        identity = """'{"cluster_uuid":"a","incarnation":"b","system_identifier":"c","node_id":3}'::jsonb"""
        def request(identity, sxid=77, sts=100, tx=4141, coord=102008, writer=999):
            return f"partdist.repair_moved_branch_identity({identity},102009,{sxid},{sts},{tx},{coord},{writer})"
        def refused(call):
            sql(f"""DO $$ BEGIN PERFORM {call};
                    RAISE EXCEPTION 'unexpected successful participant repair';
                    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;END $$""")
        for wrong in [f"{identity}-'cluster_uuid'",f"{identity}||'{{\"node_id\":4}}'",
                      f"{identity}||'{{\"incarnation\":\"other\"}}'",f"{identity}||'{{\"extra\":7}}'"]:
            assert sql("SELECT "+request(wrong))=="f"
        for wrong in [dict(sxid=78),dict(sts=101),dict(tx=4142),dict(coord=102009),dict(writer=998)]:
            refused(request(identity,**wrong))
        for flag in ("leader","ready","proof"):
            sql(f"UPDATE partdist.state SET {flag}=false")
            refused(request(identity))
            sql(f"UPDATE partdist.state SET {flag}=true")
        assert sql("SELECT appends FROM partdist.state")=="0"
        assert sql("SELECT "+request(identity))=="t"
        assert sql("SELECT "+request(identity))=="t"
        assert sql("SELECT partdist.repair_branch_terminal(102009,77,100)->>'state'")=="original_terminal_already_verified"
        assert sql("SELECT appends FROM partdist.state")=="1"
        print("PASS original participant, endpoint, service gate, missing decision and duplicate delivery")
    finally:
        subprocess.run(ctl + ["-m","immediate","stop"],check=True,stdout=subprocess.DEVNULL)
