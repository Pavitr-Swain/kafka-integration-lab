export default function handler(req,res){
  res.status(200).json({status:'ok',service:'kafka-integration-lab-demo-api',
    mode:'hosted simulation of pipeline semantics (not a live Kafka broker)',
    endpoints:['GET /api/health','POST /api/run {count,bad,duplicates,seed} or {events:[...]}'],
    real_kafka:'docker compose up -d in the GitHub repo runs real Kafka + PostgreSQL'});
}
