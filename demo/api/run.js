import {runPipeline,sampleEvents} from './_pipeline.js';
const clamp=(v,d,min,max)=>{const n=Number.isFinite(+v)?Math.trunc(+v):d;return Math.min(max,Math.max(min,n));};
export default function handler(req,res){
  if(req.method!=='POST') return res.status(405).json({error:'POST {count,bad,duplicates,seed} or {events:[...]} required'});
  const body=req.body||{};
  let events;
  if(Array.isArray(body.events)){
    if(body.events.length>500) return res.status(400).json({error:'events max 500 per run'});
    events=body.events;
  }else{
    const count=clamp(body.count,60,1,500),bad=clamp(body.bad,4,0,100),
          duplicates=clamp(body.duplicates,1,0,100),seed=clamp(body.seed,7,0,999999);
    events=sampleEvents(count,bad,duplicates,seed);
  }
  res.status(200).json(runPipeline(events,3));
}
