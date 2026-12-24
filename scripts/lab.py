#!/usr/bin/env python3
"""Repeatable, bounded MongoDB cluster demonstration. No external dependencies."""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess as sp
import tempfile
import time
from topology import (NODES, MONGOD_NODES, GROUPS, SHARDS, ROUTER, NODE_BY_NAME, IMAGE,
                      VERSION, DATABASE, COLLECTION, NAMESPACE, BASE, PREFIX,
                      address, member_config, mongo_arguments, baseline_documents,
                      failover_document)

ROOT = Path(__file__).resolve().parents[1]
TOKEN = "__MONGOLAB__"
class LabError(RuntimeError): pass
class FatalLabError(LabError): pass
def check(condition, message):
    if not condition: raise LabError(message)
def utcnow(): return dt.datetime.now(dt.timezone.utc).isoformat()
def dump(path, obj):
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str)+"\n", encoding="utf-8")
def run(argv, timeout=30, cwd=ROOT, env=None):
    """Fail on nonzero exit; no shell, bound every subprocess."""
    try:
        r=sp.run([str(x) for x in argv], cwd=cwd, env=env, text=True,
                 stdout=sp.PIPE, stderr=sp.PIPE, timeout=timeout)
    except sp.TimeoutExpired as e:
        raise LabError(f"Timeout ({timeout}s): {argv[0]} {argv[1] if len(argv)>1 else ''}") from e
    except OSError as e:
        raise LabError(f"Unable to execute {argv[0]}: {e}") from e
    if r.returncode:
        # Keep failure evidence concise while retaining the actual command output.
        raise LabError(f"exit {r.returncode}: {argv[0]} {argv[1] if len(argv)>1 else ''}\n{(r.stdout+r.stderr)[-1800:]}")
    return r.stdout
def preflight_ports():
    held=[]
    try:
        for node in NODES:
            sock=socket.socket(socket.AF_INET,socket.SOCK_STREAM); held.append(sock)
            try: sock.bind(("127.0.0.1",node.port))
            except OSError as exc: raise LabError(f"Port {node.port} already used; no existing process will be stopped") from exc
    finally:
        for sock in held:sock.close()

class Backend:
    mode: str
    def mongo(self,node,body,timeout=30):
        # JS returns precisely one structured JSON record; shell prompts are ignored.
        code="const result=(()=>{"+body+"})(); print("+json.dumps(TOKEN)+"+EJSON.stringify(result,{relaxed:true}));"
        output=run(self.mongo_cmd(node,code),timeout=timeout,env=self.env)
        rows=[line[len(TOKEN):] for line in output.splitlines() if line.startswith(TOKEN)]
        check(len(rows)==1,f"No unique JSON receipt from {node.name}: {output[-500:]}")
        return json.loads(rows[0])
    def host(self,node): return address(node,self.mode)
    def common_shell(self,node,code):
        port=27017 if self.mode=="docker" else node.port
        uri=f"mongodb://127.0.0.1:{port}/admin?serverSelectionTimeoutMS=2500"
        if node != ROUTER: uri+="&directConnection=true"
        return ["--quiet","--norc",uri,"--eval",code]

class DockerBackend(Backend):
    mode="docker"
    env=None
    def __init__(self,project,evidence,keep):
        check(re.fullmatch(r"[a-z0-9][a-z0-9_-]*",project) is not None, "Invalid Compose project name")
        self.project=project;self.evidence=evidence;self.keep=keep;self.started=False
        self.compose=["docker","compose","--ansi","never","--project-name",project,"--file",str(ROOT/"compose.yaml")]
    def preflight(self):
        check(shutil.which("docker"),"Docker CLI missing; use Docker Desktop/Engine or verified native mode.")
        host_override=os.environ.get("DOCKER_HOST","")
        check(not host_override or host_override.startswith(("unix://","npipe://")),
              "Remote Docker host is not allowed in this local laboratory")
        context=run(["docker","context","show"],15).strip()
        endpoint=json.loads(run(["docker","context","inspect",context,"--format","{{json .Endpoints.docker.Host}}"],15))
        check(isinstance(endpoint,str) and endpoint.startswith(("unix://","npipe://")),
              "Docker context must point to a local Unix/named-pipe endpoint")
        run(["docker","info","--format","{{.ServerVersion}}"],15)
        run(self.compose+["config","--quiet"],20)
        check(not run(self.compose+["ps","-aq"],15).strip(),"Compose project already contains containers; choose a fresh project name.")
        volumes=run(["docker","volume","ls","-q","--filter",f"label=com.docker.compose.project={self.project}"],15).strip()
        check(not volumes,"Compose project already contains volumes; choose a fresh project name.")
        networks=run(["docker","network","ls","-q","--filter",f"label=com.docker.compose.project={self.project}"],15).strip()
        check(not networks,"Compose project already contains networks; choose a fresh project name.")
        preflight_ports()
    def start_mongods(self):
        self.started=True
        run(self.compose+["up","-d",*[n.name for n in MONGOD_NODES]],240)
    def start_router(self):run(self.compose+["up","-d","router"],90)
    def start(self,node):run(self.compose+["start",node.name],45)
    def kill(self,node):run(self.compose+["kill","-s","SIGKILL",node.name],45)
    def mongo_cmd(self,node,code):
        return self.compose+["exec","-T",node.name,"mongosh",*self.common_shell(node,code)]
    def collect(self):
        if not self.started:return
        try:(self.evidence/"compose-ps.txt").write_text(run(self.compose+["ps","-a"],20))
        except LabError as e:(self.evidence/"compose-ps-error.txt").write_text(str(e))
        # Logs specific to the project; cap to useful last lines per service.
        try:(self.evidence/"docker-tail.log").write_text(run(self.compose+["logs","--no-color","--tail","120"],40))
        except LabError as e:(self.evidence/"docker-logs-error.txt").write_text(str(e))
    def cleanup(self):
        if self.started and not self.keep:
            run(self.compose+["down","--volumes","--remove-orphans","--timeout","5"],100)
            check(not run(self.compose+["ps","-aq"],15).strip(),"Lab containers remain after cleanup")
            check(not run(["docker","volume","ls","-q","--filter",f"label=com.docker.compose.project={self.project}"],15).strip(),"Lab volumes remain after cleanup")
        return {"performed":self.started and not self.keep,"project":self.project,"kept":bool(self.keep and self.started)}

class NativeBackend(Backend):
    """Optional test backend using extracted, verified official binaries; no system install."""
    mode="native"
    def __init__(self,server_bin,shell_bin,evidence):
        self.server_bin=Path(server_bin).resolve();self.shell_bin=Path(shell_bin).resolve()
        self.evidence=evidence; self.procs={};self.state=None
        self.env=os.environ.copy()
    def preflight(self):
        for p in (self.server_bin/"mongod",self.server_bin/"mongos",self.shell_bin):
            check(p.is_file() and os.access(p,os.X_OK),f"Binary absent/nonexecutable: {p.name}")
        version=run([self.server_bin/"mongod","--version"],15)
        check(f"db version v{VERSION}" in version,"Native server version differs from pinned image")
        preflight_ports()
        runtime=ROOT/".runtime";runtime.mkdir(exist_ok=True)
        self.state=Path(tempfile.mkdtemp(prefix="native-",dir=runtime))
        home=self.state/"home";home.mkdir()
        # Isolate mongosh history, preferences and telemetry files from the user's environment.
        self.env.update({"HOME":str(home),"MONGOSH_DISABLE_TELEMETRY":"1"})
        (self.evidence/"native-versions.txt").write_text(version+"\n"+run([self.shell_bin,"--version"],15,env=self.env))
    def start(self,node):
        old=self.procs.get(node.name)
        check(old is None or old.poll() is not None,f"{node.name} already running")
        dbpath=self.state/node.name/"db"; dbpath.mkdir(parents=True,exist_ok=True)
        logpath=self.state/node.name/"mongod.log"
        args=mongo_arguments(node,"native",dbpath=dbpath,logpath=logpath)
        with (self.state/node.name/"process.log").open("ab") as out:
            proc=sp.Popen([str(self.server_bin/args[0]),*args[1:]],cwd=self.state,
                          env=self.env, stdout=out, stderr=sp.STDOUT)
        self.procs[node.name]=proc
    def start_mongods(self):
        for node in MONGOD_NODES:self.start(node)
    def start_router(self):self.start(ROUTER)
    def kill(self,node):
        proc=self.procs[node.name]
        check(proc.poll() is None,f"{node.name} not running")
        proc.kill();proc.wait(timeout=15)
        check(proc.returncode is not None,"Process did not stop")
    def mongo_cmd(self,node,code):
        proc=self.procs.get(node.name)
        if proc is None:
            raise FatalLabError(f"Native {node.name} was not started by this run; refusing connection.")
        if proc.poll() is not None:
            raise FatalLabError(f"Native {node.name} exited unexpectedly ({proc.returncode}); see scoped startup logs. Not retrying.")
        return [self.shell_bin,*self.common_shell(node,code)]
    def collect(self):
        if self.state is None:return
        records={}
        for node in NODES:
            p=self.procs.get(node.name)
            records[node.name]={"pid":p.pid if p else None,"returncode":p.poll() if p else None,"port":node.port}
            for name in ("mongod.log","process.log"):
                log=self.state/node.name/name
                if log.exists():
                    lines=log.read_text(errors="replace").splitlines()[-120:]
                    (self.evidence/f"{node.name}-{name}").write_text("\n".join(lines)+"\n")
        dump(self.evidence/"native-processes.json",records)
    def cleanup(self):
        if self.state is None:return {"performed":False,"kept":False}
        # Only the processes started by this run, never kill by port/name.
        for p in self.procs.values():
            if p.poll() is None:p.terminate()
        deadline=time.monotonic()+15
        for p in self.procs.values():
            if p.poll() is None:
                try:p.wait(timeout=max(0.1,deadline-time.monotonic()))
                except sp.TimeoutExpired:p.kill();p.wait(timeout=5)
        check(all(p.poll() is not None for p in self.procs.values()),"Own native processes still running")
        shutil.rmtree(self.state)
        return {"performed":True,"kept":False,"own_processes_stopped":len(self.procs)}

# Explicit query endpoints and verification of election/config state.
STATUS_JS=r'''
const s=db.adminCommand({replSetGetStatus:1});
const c=db.adminCommand({replSetGetConfig:1});
if(!s.ok || !c.ok) throw Error("replica set status/config failed");
return {
  set:s.set,term:Number(s.term),configVersion:Number(c.config.version),
  votingMembersCount:s.votingMembersCount,
  majorityVoteCount:s.majorityVoteCount,
  writeMajorityCount:s.writeMajorityCount,
  writableVotingMembersCount:s.writableVotingMembersCount,
  members:s.members.map(m=>({name:m.name,health:m.health,state:m.state,stateStr:m.stateStr,
                             optimeDate:m.optimeDate,lastHeartbeatMessage:m.lastHeartbeatMessage||""})),
  configMembers:c.config.members.map(m=>({name:m.host,votes:m.votes,priority:m.priority,
                                           arbiterOnly:!!m.arbiterOnly})),
  electionCandidateMetrics:s.electionCandidateMetrics||null,
  electionParticipantMetrics:s.electionParticipantMetrics||null
};
'''
def verify_snapshot(s,group,expected_hosts,down=None):
    check(s["set"]==group,f"Wrong replica set: {s['set']}")
    n=len(expected_hosts); majority=n//2+1
    check(s["votingMembersCount"]==n,"Unexpected number of voting members")
    check(s["majorityVoteCount"]==majority,"Unexpected required votes")
    check(s["writeMajorityCount"]==majority,"Unexpected write majority")
    check(s["writableVotingMembersCount"]==n,"Voting members must all be data-bearing")
    conf=s["configMembers"]
    check({m["name"] for m in conf}==set(expected_hosts) and len(conf)==n,"Membership changed")
    check(all(m["votes"]==1 and m["priority"]==1 and not m["arbiterOnly"] for m in conf), "All members must vote and hold data")
    members=s["members"]
    check({m["name"] for m in members}==set(expected_hosts) and len(members)==n,"Status membership differs")
    available=[m for m in members if m["health"]==1]
    expected=set(expected_hosts)-({down} if down else set())
    check({m["name"] for m in available}==expected,"Unexpected live members")
    primaries=[m for m in available if m["stateStr"]=="PRIMARY"]
    check(len(primaries)==1,"Need exactly one live PRIMARY")
    check(all(m["stateStr"] in ("PRIMARY","SECONDARY") for m in available),"Not all live nodes are PRIMARY/SECONDARY")
    return primaries[0]["name"]

def verify_distribution(data,expected):
    check(data["total"]==sum(expected.values()),"Unexpected document count through mongos")
    rows=data["distribution"]
    check(len(rows)==3 and {r["shard"] for r in rows}==set(SHARDS),"Data distribution does not include 3 shards")
    check(all(r["owned"]==expected[r["shard"]] and r["orphans"]==0 for r in rows),"Owned docs or orphan counts differ")
    check(len(data["documents"])==data["total"] and len({d["_id"] for d in data["documents"]})==data["total"],"Missing or duplicate document IDs")
    for d in data["documents"]:
        group=SHARDS[0] if d["k"]<100 else SHARDS[1] if d["k"]<200 else SHARDS[2]
        check(d["segment"]==PREFIX[group],"Unexpected document key/segment")
    check(set(data["chunkOwners"])==set(SHARDS),"Chunk metadata does not include three shards")
    expected_chunks={
        "shardA": ({"k":{"$minKey":1}},{"k":100}),
        "shardB": ({"k":100},{"k":200}),
        "shardC": ({"k":200},{"k":{"$maxKey":1}}),
    }
    chunks=data["chunks"]
    check(len(chunks)==3 and {c["shard"] for c in chunks}==set(expected_chunks),"Expected three distinct owned chunks")
    check(all((c["min"],c["max"])==expected_chunks[c["shard"]] for c in chunks),
          "Chunk ranges do not match the specified A/B/C ownership")
    return data

class Lab:
    def __init__(self,engine,out):
        self.engine=engine;self.out=out
        self.summary={"status":"RUNNING","backend":engine.mode,"started_at":utcnow(),
                      "mongodb_version":VERSION,"docker_image":IMAGE,"topology":{n.name:n.port for n in NODES},
                      "replica_sets":{},"failovers":[]}
        self.expected={g:4 for g in SHARDS}
    def log(self,msg):
        row=f"[{utcnow()}] {msg}"
        print(row,flush=True)
        with (self.out/"run.log").open("a",encoding="utf-8") as f:f.write(row+"\n")
    def poll(self,description,fn,seconds=150):
        deadline=time.monotonic()+seconds; last=None
        while time.monotonic()<deadline:
            try:return fn()
            except FatalLabError:raise
            except (LabError,KeyError,ValueError,TypeError) as e:
                last=e;time.sleep(2)
        raise LabError(f"Timed out: {description}. Last error: {last}")
    def ping(self,node):
        def probe():
            result=self.engine.mongo(node,"return db.adminCommand({ping:1});",15)
            check(result.get("ok")==1,f"{node.name} not ready")
            return result
        self.poll(f"ping {node.name}",probe,120)
    def state(self,group,down=None,min_term=None,not_primary=None):
        hosts=[self.engine.host(n) for n in GROUPS[group]]
        def probe():
            error=None
            for node in GROUPS[group]:
                if self.engine.host(node)==down:continue
                try:
                    snap=self.engine.mongo(node,STATUS_JS,15)
                    primary=verify_snapshot(snap,group,hosts,down)
                    if min_term is not None:check(snap["term"]>=min_term,"Election term not advanced")
                    if not_primary is not None:check(primary!=not_primary,"Previous primary has not changed")
                    target=next(n for n in GROUPS[group] if self.engine.host(n)==primary)
                    hello=self.engine.mongo(target,"return db.adminCommand({hello:1});",15)
                    check(hello.get("isWritablePrimary") is True,"Selected member is not writable PRIMARY")
                    # Capture candidate metrics on the elected primary, not a follower.
                    if node!=target:snap=self.engine.mongo(target,STATUS_JS,15)
                    check(verify_snapshot(snap,group,hosts,down)==primary,"Primary changed while reading state")
                    if min_term is not None:check(snap["term"]>=min_term,"Election term regressed")
                    return snap, target
                except FatalLabError:raise
                except (LabError,KeyError,ValueError,TypeError) as e:error=e
            raise LabError(f"Replica state {group} not ready: {error}")
        return self.poll(f"state of {group}",probe,150)
    def initialize(self):
        self.log("Starting 15 mongod processes")
        self.engine.start_mongods()
        for node in MONGOD_NODES:self.ping(node)
        for group in ("cfg",*SHARDS):
            conf=member_config(group,self.engine.mode)
            result=self.engine.mongo(GROUPS[group][0],"const r=rs.initiate("+json.dumps(conf)+"); if(!r.ok)throw Error(EJSON.stringify(r)); return r;",60)
            check(result["ok"]==1,f"initiate {group} failed")
            snap,primary=self.state(group)
            dump(self.out/f"{group}-initial.json",snap)
            self.summary["replica_sets"][group]={"initial_primary":self.engine.host(primary),
                "members":len(snap["configMembers"]),"votes_required":snap["majorityVoteCount"],
                "term":snap["term"],"config_version":snap["configVersion"]}
            self.log(f"{group}: {len(snap['members'])} voting members, primary={self.engine.host(primary)}, majority={snap['majorityVoteCount']}, term={snap['term']}")
        self.engine.start_router();self.ping(ROUTER)
        version=self.engine.mongo(ROUTER,"return {version:db.version(),hello:db.adminCommand({hello:1})};",30)
        check(version["version"]==VERSION and version["hello"].get("msg")=="isdbgrid","Not the required mongos/version")
        dump(self.out/"mongos-version.json",version)
        self.summary["router_version"]=version["version"]
        self.log("mongos ready: version "+version["version"])
    def distribution(self):
        js=f'''
        const ns={json.dumps(NAMESPACE)}, c=db.getSiblingDB({json.dumps(DATABASE)}).getCollection({json.dumps(COLLECTION)});
        const ds=db.getSiblingDB("admin").aggregate([{{$shardedDataDistribution:{{}}}},{{$match:{{ns:ns}}}}]).toArray();
        if(ds.length!==1)throw Error("Expected one sharded distribution record");
        const cfg=db.getSiblingDB("config"), meta=cfg.collections.findOne({{_id:ns}});
        if(!meta)throw Error("Collection not sharded");
        return {{total:c.countDocuments({{}}),documents:c.find({{}}).sort({{k:1}}).toArray(),
          distribution:ds[0].shards.map(x=>({{shard:x.shardName,owned:Number(x.numOwnedDocuments),orphans:Number(x.numOrphanedDocs)}})),
          chunkOwners:cfg.chunks.distinct("shard",{{uuid:meta.uuid}}),
          chunks:cfg.chunks.find({{uuid:meta.uuid}},{{_id:0,min:1,max:1,shard:1}}).toArray()}};
        '''
        def probe():return verify_distribution(self.engine.mongo(ROUTER,js,60),self.expected)
        return self.poll("sharded collection ownership and count",probe,120)
    def setup_data(self):
        def admin(command,timeout=90):
            return self.engine.mongo(ROUTER,"const r=db.adminCommand("+json.dumps(command)+"); if(!r.ok||r.writeErrors||r.writeConcernError)throw Error(EJSON.stringify(r));return r;",timeout)
        admin({"balancerStop":1,"maxTimeMS":60000})
        for group in SHARDS:
            seed=group+"/"+",".join(self.engine.host(n) for n in GROUPS[group])
            admin({"addShard":seed,"name":group})
        r=admin({"listShards":1});check({s["_id"] for s in r["shards"]}==set(SHARDS),"Shards list mismatch")
        dump(self.out/"shards.json",r)
        admin({"enableSharding":DATABASE,"primaryShard":"shardA"})
        admin({"shardCollection":NAMESPACE,"key":{"k":1}})
        data=baseline_documents()
        self.insert(data)
        for k in (100,200):admin({"split":NAMESPACE,"middle":{"k":k}})
        for k,g in ((150,"shardB"),(250,"shardC")):
            admin({"moveChunk":NAMESPACE,"find":{"k":k},"to":g,"_waitForDelete":True},120)
        actual=self.distribution()
        dump(self.out/"baseline-data.json",actual)
        self.summary["baseline"]={"documents":actual["total"],"owned":{x["shard"]:x["owned"] for x in actual["distribution"]},
                                  "orphans":sum(x["orphans"] for x in actual["distribution"])}
        self.log(f"INSERT/READ through mongos: {actual['total']} docs, owned {self.summary['baseline']['owned']}, zero orphans")
    def insert(self,documents):
        cmd={"insert":COLLECTION,"documents":documents,"ordered":True,"writeConcern":{"w":"majority","wtimeout":20000}}
        r=self.engine.mongo(ROUTER,"const r=db.getSiblingDB("+json.dumps(DATABASE)+").runCommand("+json.dumps(cmd)+");if(!r.ok||r.writeErrors||r.writeConcernError)throw Error(EJSON.stringify(r));return {ok:r.ok,n:r.n};",60)
        check(r["n"]==len(documents),"Wrong inserted document count")
        return r
    def vote_logs(self,group,old,evidence):
        result={}
        for node in GROUPS[group]:
            if node==old:continue
            log=self.engine.mongo(node,r'''const r=db.adminCommand({getLog:"global"});if(!r.ok)throw Error("getLog failed");return r.log.filter(x=>/election|vote|primary|stepdown|step up/i.test(x)).slice(-160);''',25)
            result[self.engine.host(node)]=log
        dump(self.out/f"{group}-election-logs.json",result)
        check(any(any(re.search(r"elect|vote",line,re.I) for line in rows) for rows in result.values()),"Election/vote log messages missing")
        evidence["election_log_lines"]=sum(map(len,result.values()))
    def failover(self,group):
        before,old=self.state(group)
        old_host=self.engine.host(old)
        dump(self.out/f"{group}-before-failure.json",before)
        self.log(f"{group}: abrupt SIGKILL of current PRIMARY {old_host}, term={before['term']}")
        t0=time.monotonic();self.engine.kill(old)
        after,new=self.state(group,down=old_host,min_term=before["term"]+1,not_primary=old_host)
        elapsed=time.monotonic()-t0
        dump(self.out/f"{group}-after-election.json",after)
        check(before["configVersion"]==after["configVersion"] and before["configMembers"]==after["configMembers"],"Manual or unexpected membership reconfiguration")
        evidence={"shard":group,"old_primary":old_host,"new_primary":self.engine.host(new),
                  "old_term":before["term"],"new_term":after["term"],"majority_votes_required":after["majorityVoteCount"],
                  "live_voters":sum(m["health"]==1 for m in after["members"]),
                  "election_seconds":round(elapsed,2),
                  "candidate_metrics":after["electionCandidateMetrics"],
                  "config_version_before":before["configVersion"],"config_version_after":after["configVersion"]}
        self.vote_logs(group,old,evidence)
        self.log(f"{group}: new PRIMARY {evidence['new_primary']}; term {before['term']} -> {after['term']}; {evidence['live_voters']} live voters, majority {evidence['majority_votes_required']}")
        # A targeted majority write to the affected shard; no retry on uncertain insert.
        doc=failover_document(group)
        receipt=self.insert([doc])
        self.expected[group]+=1
        data=self.distribution()
        found=[x for x in data["documents"] if x["_id"]==doc["_id"]]
        check(len(found)==1 and found[0]==doc,"Document not read back exactly in full collection")
        read=self.engine.mongo(ROUTER,
              "return db.getSiblingDB("+json.dumps(DATABASE)+").getCollection("+json.dumps(COLLECTION)+").findOne("+json.dumps({"k":doc["k"]})+");",25)
        check(read==doc,"Targeted read through mongos differs from the acknowledged document")
        evidence["write_concern"]="majority";evidence["insert_receipt"]=receipt
        evidence["read_back"]=read;evidence["documents_while_down"]=data["total"]
        evidence["owned_while_down"]={r["shard"]:r["owned"] for r in data["distribution"]}
        dump(self.out/f"{group}-data-while-down.json",data)
        self.log(f"{group}: confirmed majority write and read during outage; {data['total']} total docs")
        self.engine.start(old);self.ping(old)
        recovered,recovery_primary=self.state(group)
        dump(self.out/f"{group}-recovered.json",recovered)
        check(after["configVersion"]==recovered["configVersion"] and after["configMembers"]==recovered["configMembers"],"Membership changed after restart")
        evidence["recovered_members"]=sum(m["health"]==1 for m in recovered["members"])
        evidence["former_primary_after_restart"]=next(m["stateStr"] for m in recovered["members"] if m["name"]==old_host)
        evidence["recovery_primary"]=self.engine.host(recovery_primary)
        evidence["config_version_recovered"]=recovered["configVersion"]
        self.summary["failovers"].append(evidence)
        dump(self.out/"summary.json",self.summary)
        self.log(f"{group}: rejoined {old_host}; 4 healthy members, roles {evidence['former_primary_after_restart']}, membership unchanged")
    def verify_final(self):
        data=self.distribution()
        dump(self.out/"final-data.json",data)
        check(data["total"]==15,"Expected 12 baseline + 3 failover docs")
        expected_docs=baseline_documents()+[failover_document(g) for g in SHARDS]
        check({d["_id"]:d for d in data["documents"]}=={d["_id"]:d for d in expected_docs},"Final document set differs")
        for group in ("cfg",*SHARDS):
            snap,_=self.state(group)
            dump(self.out/f"{group}-final.json",snap)
        check(len(self.summary["failovers"])==3,"Not all shard failovers performed")
        self.summary["final"]={"documents":data["total"],"owned":{r["shard"]:r["owned"] for r in data["distribution"]},
                               "orphans":sum(r["orphans"] for r in data["distribution"])}
        self.log(f"PASS: 15 docs through mongos, 5 owned docs on each of A/B/C; all four replica sets healthy")

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend",choices=("docker","native"),default="docker")
    parser.add_argument("--server-bin",help="Native folder containing verified mongod and mongos")
    parser.add_argument("--mongosh",help="Native path to verified mongosh")
    parser.add_argument("--project",default=f"mongo-lab-{int(time.time())}-{os.getpid()}")
    parser.add_argument("--evidence",type=Path,default=ROOT/"evidence"/"latest")
    parser.add_argument("--keep",action="store_true",help="Keep own Docker cluster instead of cleaning up (native always cleans up)")
    args=parser.parse_args()
    out=args.evidence.resolve()
    check(not out.exists(),f"Evidence directory already exists: {out}; choose a new directory")
    out.mkdir(parents=True)
    if args.backend=="native":
        check(args.server_bin and args.mongosh and not args.keep,"Native requires --server-bin and --mongosh; cannot --keep")
        engine=NativeBackend(args.server_bin,args.mongosh,out)
    else:engine=DockerBackend(args.project,out,args.keep)
    lab=Lab(engine,out)
    exit_code=1
    try:
        engine.preflight();lab.initialize();lab.setup_data()
        for group in SHARDS:lab.failover(group)
        lab.verify_final()
        lab.summary["status"]="PASS";exit_code=0
    except (LabError,KeyboardInterrupt,ValueError,KeyError,OSError) as exc:
        lab.summary["status"]="FAIL";lab.summary["error"]=str(exc)
        lab.log("FAIL: "+str(exc))
    finally:
        try:engine.collect()
        except Exception as exc:lab.summary["log_collection_error"]=str(exc)
        try:lab.summary["cleanup"]=engine.cleanup()
        except Exception as exc:
            lab.summary["status"]="FAIL";lab.summary["cleanup_error"]=str(exc);exit_code=1
        lab.summary["finished_at"]=utcnow()
        dump(out/"summary.json",lab.summary)
        lab.log("Summary: "+str(out/"summary.json"))
    return exit_code

if __name__=="__main__":
    raise SystemExit(main())
