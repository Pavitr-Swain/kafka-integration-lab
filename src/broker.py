"""In-memory Kafka-style broker simulation: topics, partitions, offsets,
consumer groups with committed offsets. Lets the whole lab run and be tested
with NO broker; docker-compose.yml provides real Kafka for the same flow."""
import hashlib
class Record:
    def __init__(self,topic,partition,offset,key,value):
        self.topic,self.partition,self.offset,self.key,self.value=topic,partition,offset,key,value
    def __repr__(self): return f"Record({self.topic}[{self.partition}]@{self.offset} key={self.key})"
class SimBroker:
    def __init__(self,partitions=3):
        self.partitions=partitions; self.topics={}; self.committed={}
    def _partition(self,key):
        return int(hashlib.md5(str(key).encode()).hexdigest(),16)%self.partitions if key else 0
    def produce(self,topic,key,value):
        p=self._partition(key); log=self.topics.setdefault(topic,{}).setdefault(p,[])
        rec=Record(topic,p,len(log),key,value); log.append(rec); return rec
    def poll(self,topic,group,max_records=100):
        """Return uncommitted records for a consumer group (at-least-once)."""
        out=[]
        for p in sorted(self.topics.get(topic,{})):
            start=self.committed.get((group,topic,p),0)
            out+=self.topics[topic][p][start:start+max_records]
        return sorted(out,key=lambda r:(r.partition,r.offset))[:max_records]
    def commit(self,group,record):
        k=(group,record.topic,record.partition)
        self.committed[k]=max(self.committed.get(k,0),record.offset+1)
    def lag(self,topic,group):
        return sum(len(log)-self.committed.get((group,topic,p),0)
                   for p,log in self.topics.get(topic,{}).items())
