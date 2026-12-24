"""One authoritative topology for Docker and the portable lab."""
from dataclasses import dataclass

IMAGE = "mongo:7.0.50-jammy@sha256:6906055e7ba07510fd90079afd6e7e77b353e8dc0b8a5d13954a9eae1a71a8b9"
VERSION = "7.0.50"
DATABASE = "heatlab"
COLLECTION = "readings"
NAMESPACE = f"{DATABASE}.{COLLECTION}"

@dataclass(frozen=True)
class Node:
    name: str
    port: int
    group: str

GROUPS = {
    "shardA": tuple(Node(f"a{i}", 60000+i, "shardA") for i in range(4)),
    "shardB": tuple(Node(f"b{i}", 50000+i, "shardB") for i in range(4)),
    "shardC": tuple(Node(f"c{i}", 40000+i, "shardC") for i in range(4)),
    "cfg": tuple(Node(f"cfg{i}", 30000+i, "cfg") for i in range(3)),
}
SHARDS = ("shardA", "shardB", "shardC")
PREFIX = {"shardA": "A", "shardB": "B", "shardC": "C"}
BASE = {"shardA": 0, "shardB": 100, "shardC": 200}
MONGOD_NODES = tuple(n for group in GROUPS.values() for n in group)
ROUTER = Node("router", 20000, "mongos")
NODES = MONGOD_NODES + (ROUTER,)
NODE_BY_NAME = {n.name: n for n in NODES}

def address(node: Node, mode: str) -> str:
    if mode == "docker":
        return f"{node.name}:27017"
    if mode == "native":
        return f"localhost:{node.port}"
    raise ValueError(f"Unknown mode: {mode}")

def mongo_arguments(node: Node, mode: str, dbpath=None, logpath=None):
    """Do not publish an unauthenticated service outside the lab."""
    port = 27017 if mode == "docker" else node.port
    bind = ["--bind_ip_all"] if mode == "docker" else ["--bind_ip", "127.0.0.1"]
    if node == ROUTER:
        configdb = "cfg/" + ",".join(address(n, mode) for n in GROUPS["cfg"])
        args = ["mongos", "--port", str(port), *bind, "--configdb", configdb]
    else:
        role = "--configsvr" if node.group == "cfg" else "--shardsvr"
        args = ["mongod", role, "--replSet", node.group, "--port", str(port), *bind,
                "--wiredTigerCacheSizeGB", "0.25", "--oplogSize", "128",
                "--setParameter", "diagnosticDataCollectionEnabled=false"]
        if mode == "docker":
            args += ["--dbpath", "/data/db"]
        elif dbpath is not None:
            args += ["--dbpath", str(dbpath)]
    if logpath is not None:
        args += ["--logpath", str(logpath), "--logappend"]
    return args

def member_config(group: str, mode: str):
    cfg = {"_id": group, "members": [
        {"_id": i, "host": address(n, mode), "votes": 1, "priority": 1}
        for i, n in enumerate(GROUPS[group])
    ]}
    if group == "cfg":
        cfg["configsvr"] = True
    return cfg

def baseline_documents():
    return [
        {"_id": f"{PREFIX[g]}-{i}", "k": BASE[g]+i, "segment": PREFIX[g],
         "temperature": 70+i, "kind": "demo"}
        for g in SHARDS for i in range(1,5)
    ]

def failover_document(group: str):
    return {"_id": f"{PREFIX[group]}-during-failure", "k": BASE[group]+50,
            "segment": PREFIX[group], "temperature": 75, "kind": "failover"}
