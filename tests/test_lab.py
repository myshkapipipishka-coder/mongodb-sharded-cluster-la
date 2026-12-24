import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from topology import *
from lab import verify_snapshot,verify_distribution,LabError
from generate_compose import render

class Tests(unittest.TestCase):
    def chunks(self):
        return [
            {"shard":"shardA","min":{"k":{"$minKey":1}},"max":{"k":100}},
            {"shard":"shardB","min":{"k":100},"max":{"k":200}},
            {"shard":"shardC","min":{"k":200},"max":{"k":{"$maxKey":1}}},
        ]

    def test_exact_ports_and_roles(self):
        self.assertEqual(len(NODES),16)
        self.assertEqual(len(MONGOD_NODES),15)
        self.assertEqual(len({n.port for n in NODES}),16)
        self.assertEqual({n.port for n in GROUPS['shardA']},set(range(60000,60004)))
        self.assertEqual({n.port for n in GROUPS['shardB']},set(range(50000,50004)))
        self.assertEqual({n.port for n in GROUPS['shardC']},set(range(40000,40004)))
        self.assertEqual({n.port for n in GROUPS['cfg']},set(range(30000,30003)))
        self.assertEqual(ROUTER.port,20000)
        for n in MONGOD_NODES:
            args=mongo_arguments(n,'docker')
            self.assertIn('--configsvr' if n.group=='cfg' else '--shardsvr',args)
            self.assertIn('--replSet',args);self.assertEqual(args[args.index('--replSet')+1],n.group)
        self.assertEqual(mongo_arguments(ROUTER,'docker')[-1],"cfg/cfg0:27017,cfg1:27017,cfg2:27017")

    def test_compose_exact_and_local_ports(self):
        self.assertEqual((Path(__file__).resolve().parents[1]/'compose.yaml').read_text(),render())
        for n in NODES:
            self.assertIn(f"127.0.0.1:{n.port}:27017",render())
        self.assertEqual(render().count('image: "'+IMAGE+'"'),16)

    def test_replsets_and_majority(self):
        for mode in ('docker','native'):
            for group,nodes in GROUPS.items():
                c=member_config(group,mode)
                self.assertEqual([m['host'] for m in c['members']],[address(n,mode) for n in nodes])
                self.assertTrue(all(m['votes']==1 and m['priority']==1 for m in c['members']))
                self.assertEqual(c.get('configsvr',False),group=='cfg')
                self.assertEqual(len(nodes)//2+1,2 if group=='cfg' else 3)

    def fixture(self):
        # Synthetic state to unit-test verifier only, never evidence of a MongoDB run.
        hosts=[address(n,'docker') for n in GROUPS['shardA']]
        snap={"set":"shardA","term":2,"configVersion":1,"votingMembersCount":4,
              "majorityVoteCount":3,"writeMajorityCount":3,"writableVotingMembersCount":4,
              "members":[{"name":h,"health":1,"stateStr":"PRIMARY" if i==0 else "SECONDARY"} for i,h in enumerate(hosts)],
              "configMembers":[{"name":h,"votes":1,"priority":1,"arbiterOnly":False} for h in hosts]}
        return snap,hosts
    def test_election_check_positive(self):
        s,h=self.fixture()
        self.assertEqual(verify_snapshot(s,"shardA",h),h[0])
        s['members'][0].update(health=0,stateStr='DOWN')
        s['members'][1]['stateStr']='PRIMARY'
        self.assertEqual(verify_snapshot(s,"shardA",h,down=h[0]),h[1])
    def test_election_reject_two_down(self):
        s,h=self.fixture()
        s['members'][0].update(health=0,stateStr='DOWN')
        s['members'][1].update(health=0,stateStr='DOWN')
        with self.assertRaises(LabError):verify_snapshot(s,"shardA",h,down=h[0])
    def test_election_reject_duplicate_primary_wrong_votes(self):
        s,h=self.fixture();s['members'][1]['stateStr']='PRIMARY'
        with self.assertRaises(LabError):verify_snapshot(s,"shardA",h)
        s,h=self.fixture();s['majorityVoteCount']=2
        with self.assertRaises(LabError):verify_snapshot(s,"shardA",h)
    def test_distribution_positive_and_reject_orphans(self):
        docs=baseline_documents();expect={g:4 for g in SHARDS}
        x={"total":12,"documents":docs,"distribution":[{"shard":g,"owned":4,"orphans":0} for g in SHARDS],"chunkOwners":list(SHARDS),"chunks":self.chunks()}
        self.assertEqual(verify_distribution(x,expect),x)
        x['distribution'][0]['orphans']=1
        with self.assertRaises(LabError):verify_distribution(x,expect)
    def test_distribution_reject_missing_duplicate(self):
        docs=baseline_documents();expect={g:4 for g in SHARDS}
        x={"total":12,"documents":docs[:-1]+[docs[0]],"distribution":[{"shard":g,"owned":4,"orphans":0} for g in SHARDS],"chunkOwners":list(SHARDS),"chunks":self.chunks()}
        with self.assertRaises(LabError):verify_distribution(x,expect)
    def test_distribution_reject_swapped_chunk_owners(self):
        x={"total":12,"documents":baseline_documents(),"distribution":[{"shard":g,"owned":4,"orphans":0} for g in SHARDS],"chunkOwners":list(SHARDS),"chunks":self.chunks()}
        x["chunks"][0]["shard"],x["chunks"][1]["shard"]=x["chunks"][1]["shard"],x["chunks"][0]["shard"]
        with self.assertRaises(LabError):verify_distribution(x,{g:4 for g in SHARDS})
    def test_inserts_nonoverlap(self):
        docs=baseline_documents()+[failover_document(g) for g in SHARDS]
        self.assertEqual(len(docs),15);self.assertEqual(len({d["_id"] for d in docs}),15)
        self.assertEqual(len({d["k"] for d in docs}),15)
        for g in SHARDS:
            self.assertEqual(sum(d['segment']==PREFIX[g] for d in docs),5)

if __name__=='__main__': unittest.main()
