// Hosted simulation of the lab's pipeline semantics (JS port of src/*.py):
// keyed partitioning -> schema validation -> idempotent consume -> DLQ.
// This is NOT a live Kafka broker; docker-compose.yml runs real Kafka.
const REQUIRED = {event_id:'string',order_id:'string',customer_id:'string',sku:'string',quantity:'number',unit_price_inr:'number',event_ts:'string'};
export function validateEvent(e){
  if(!e || typeof e!=='object' || Array.isArray(e)) return ['not_an_object'];
  const errors=[];
  for(const [f,t] of Object.entries(REQUIRED)){
    if(e[f]===undefined||e[f]===null||e[f]==='') errors.push('missing:'+f);
    else if(typeof e[f]!==t || (t==='number'&&!Number.isFinite(e[f]))) errors.push('type:'+f);
  }
  if(Number.isInteger(e.quantity)&&e.quantity<=0) errors.push('invalid:quantity<=0');
  if(typeof e.unit_price_inr==='number'&&e.unit_price_inr<0) errors.push('invalid:unit_price_inr<0');
  return errors;
}
function hashKey(key){let h=0;const s=String(key??'');for(let i=0;i<s.length;i++){h=(h*31+s.charCodeAt(i))>>>0;}return h;}
// Deterministic PRNG so runs are reproducible from a seed.
function rng(seed){let a=(seed>>>0)||7;return()=>{a|=0;a=a+0x6D2B79F5|0;let t=Math.imul(a^a>>>15,1|a);t=t+Math.imul(t^t>>>7,61|t)^t;return((t^t>>>14)>>>0)/4294967296;};}
export function sampleEvents(count=60,bad=4,duplicates=1,seed=7){
  const r=rng(seed),out=[],skus=['SKU-100','SKU-101','SKU-102'],prices=[499,799,1899];
  for(let i=0;i<count;i++) out.push({event_id:`evt-${String(i).padStart(4,'0')}`,order_id:`ORD-${20000+i}`,
    customer_id:`CUST-${String(1+Math.floor(r()*15)).padStart(4,'0')}`,sku:skus[Math.floor(r()*3)],
    quantity:1+Math.floor(r()*3),unit_price_inr:prices[Math.floor(r()*3)],event_ts:'2026-01-10T10:00:00+00:00'});
  for(let j=0;j<bad&&out.length;j++){const e={...out[j%out.length],event_id:`evt-bad-${j}`,quantity:-1};out.push(e);}
  for(let d=0;d<duplicates&&out.length;d++) out.push({...out[d%count]});
  return out;
}
export function runPipeline(events,partitions=3){
  const topics={orders:Array.from({length:partitions},()=>[]),'orders.dlq':[]};
  const committed=new Array(partitions).fill(0),processed=new Map(),dlq=[];
  let duplicates=0;
  const produced=events.map(e=>{
    const p=e&&e.customer_id?hashKey(e.customer_id)%partitions:0;
    const rec={partition:p,offset:topics.orders[p].length,key:e?.customer_id??null,value:e};
    topics.orders[p].push(rec);return rec;
  });
  // Consumer group order-service: poll uncommitted, handle, then commit.
  for(let p=0;p<partitions;p++){
    for(const rec of topics.orders[p]){
      const errors=validateEvent(rec.value);
      if(errors.length){
        const entry={event_id:rec.value?.event_id??null,partition:p,offset:rec.offset,errors,original:rec.value};
        dlq.push(entry);topics['orders.dlq'].push(entry);
      }else if(processed.has(rec.value.event_id)){duplicates++;}
      else processed.set(rec.value.event_id,rec.value);
      committed[p]=rec.offset+1;
    }
  }
  const lag=topics.orders.reduce((s,log,p)=>s+(log.length-committed[p]),0);
  const revenue=[...processed.values()].reduce((s,e)=>s+e.quantity*e.unit_price_inr,0);
  return {
    mode:'hosted simulation of pipeline semantics (not a live Kafka broker)',
    sample_data:true,topic:'orders',consumer_group:'order-service',partitions,
    produced:produced.length,
    partition_counts:topics.orders.map(l=>l.length),
    processed:processed.size,duplicates_skipped:duplicates,
    dlq:dlq.length,dlq_entries:dlq.slice(0,20),
    consumer_lag_after:lag,revenue_inr:Math.round(revenue*100)/100,
    flow:['produce (key=customer_id)','partition by key','schema validation','idempotent consume (dedupe by event_id)','invalid -> orders.dlq with reasons','commit offset after handling']
  };
}
