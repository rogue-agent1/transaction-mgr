#!/usr/bin/env python3
"""txn_mgr - Two-Phase Locking transaction manager."""
import argparse
from collections import defaultdict

class LockManager:
    def __init__(self):
        self.locks={}; self.waiters=defaultdict(list)
    def acquire(self, txn_id, resource, mode="exclusive"):
        if resource not in self.locks:
            self.locks[resource]=(txn_id,mode); return True
        holder,hmode=self.locks[resource]
        if holder==txn_id: return True
        if mode=="shared" and hmode=="shared":
            self.locks[resource]=(txn_id,mode); return True
        self.waiters[resource].append((txn_id,mode)); return False
    def release(self, txn_id):
        released=[]
        for res in list(self.locks):
            if self.locks[res][0]==txn_id: released.append(res); del self.locks[res]
        granted=[]
        for res in released:
            if self.waiters[res]:
                wtxn,wmode=self.waiters[res].pop(0)
                self.locks[res]=(wtxn,wmode); granted.append((wtxn,res))
        return granted
    def detect_deadlock(self):
        graph=defaultdict(set)
        for res,(holder,_) in self.locks.items():
            for wtxn,_ in self.waiters.get(res,[]):
                graph[wtxn].add(holder)
        visited,rec=set(),set()
        def dfs(n,path):
            visited.add(n);rec.add(n);path.append(n)
            for nb in graph.get(n,[]):
                if nb in rec: return path[path.index(nb):]
                if nb not in visited:
                    r=dfs(nb,path)
                    if r: return r
            path.pop();rec.discard(n);return None
        for n in graph:
            if n not in visited:
                r=dfs(n,[])
                if r: return r
        return None

class Transaction:
    def __init__(self, id): self.id=id;self.ops=[];self.state="active"
    def read(self, key): self.ops.append(("read",key))
    def write(self, key, val): self.ops.append(("write",key,val))

def main():
    p=argparse.ArgumentParser(description="2PL Transaction Manager"); args=p.parse_args()
    lm=LockManager(); store={"x":10,"y":20,"z":30}
    t1=Transaction(1); t2=Transaction(2)
    print("T1: read x, write y")
    print(f"  T1 lock x: {lm.acquire(1,'x','shared')}")
    print(f"  T1 read x = {store['x']}")
    print(f"  T1 lock y: {lm.acquire(1,'y','exclusive')}")
    store["y"]=store["x"]+5
    print(f"  T1 write y = {store['y']}")
    print("\nT2: read y, write x")
    print(f"  T2 lock y: {lm.acquire(2,'y','shared')} (blocked!)")
    print(f"  T2 lock x: {lm.acquire(2,'x','exclusive')} (blocked!)")
    cycle=lm.detect_deadlock()
    print(f"\nDeadlock detected: {cycle}")
    if cycle:
        victim=cycle[-1]
        print(f"Aborting T{victim}")
        granted=lm.release(victim)
        print(f"Locks granted after abort: {granted}")
    print(f"\nT1 commits")
    lm.release(1)
    print(f"Final store: {store}")

if __name__=="__main__":
    main()
