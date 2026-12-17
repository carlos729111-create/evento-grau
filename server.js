const http=require('http'),fs=require('fs'),zlib=require('zlib'),crypto=require('crypto'),{WebSocketServer}=require('ws');
const html=fs.readFileSync(__dirname+'/index.html'),gz=zlib.gzipSync(html);
const server=http.createServer((q,r)=>{if(q.url==='/health')return r.end('ok');const z=/gzip/.test(q.headers['accept-encoding']||'');
 r.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-cache',...(z?{'content-encoding':'gzip'}:{})});r.end(z?gz:html)});
/* contas: Neon (DATABASE_URL) ou arquivo local */
let db=null;const ARQ=__dirname+'/contas.json';let contas={};
async function iniciaBanco(){if(process.env.DATABASE_URL){const{Pool}=require('pg');db=new Pool({connectionString:process.env.DATABASE_URL,ssl:{rejectUnauthorized:false}});db.on('error',e=>console.error(e.message));
  await db.query('CREATE TABLE IF NOT EXISTS grau_contas(chave text PRIMARY KEY,nome text,sal text,hash text)')}else try{contas=JSON.parse(fs.readFileSync(ARQ))}catch{}}
const hash=(s,sal)=>crypto.scryptSync(s,sal,32).toString('hex');
async function entrar(nome,senha){const k=nome.toLowerCase();
 let c=db?(await db.query('SELECT * FROM grau_contas WHERE chave=$1',[k])).rows[0]:Object.hasOwn(contas,k)?contas[k]:null;
 if(!c){const sal=crypto.randomBytes(16).toString('hex');c={nome,sal,hash:hash(senha,sal)};
  if(db)await db.query('INSERT INTO grau_contas VALUES($1,$2,$3,$4)',[k,nome,sal,c.hash]);else{contas[k]=c;fs.writeFileSync(ARQ,JSON.stringify(contas))}return c.nome}
 return hash(senha,c.sal)===c.hash?c.nome:null}
const wss=new WebSocketServer({server,maxPayload:2048}),jog=new Map();let prox=1;
const NUM=['x','y','z','a','l','w','p','e','v','g','f','bx','bz','ba','bv'];
function limpa(d){if(!d||!['moto','pe','voo'].includes(d.m)||!['cb','sa','fan','bmw'].includes(d.k))return null;const o={m:d.m,k:d.k,an:['danca','cair'].includes(d.an)?d.an:'auto'};
 for(const n of NUM){if(!Number.isFinite(d[n])||Math.abs(d[n])>1000)return null;o[n]=Math.round(d[n]*1000)/1000}return o}
wss.on('connection',ws=>{const id=prox++;let tentativas=0,ocupado=false;ws.vivo=true;ws.on('pong',()=>ws.vivo=true);ws.on('error',()=>{});
 ws.on('message',async b=>{let m;try{m=JSON.parse(b)}catch{return}if(!m)return;
  if(m.t==='s'){const j=jog.get(id);if(j)j.s=limpa(m.d)||j.s;return}
  if(m.t!=='login'||ocupado||jog.has(id))return;ocupado=true;
  const erro=t=>ws.send(JSON.stringify({t:'erro',m:t}));
  try{const n=String(m.n||'').trim(),s=String(m.s||'');
   if(++tentativas>5)return ws.close();
   if(!/^[\p{L}\p{N}_ ]{2,16}$/u.test(n)||s.length<4||s.length>32)return erro('Nome ou senha inválidos.');
   const nome=await entrar(n,s);if(!nome)return erro('Senha errada para esse nome.');
   for(const[i,j]of jog)if(j.n===nome){jog.delete(i);j.ws.send(JSON.stringify({t:'erro',m:'Sua conta entrou em outro aparelho.'}));j.ws.close()}
   if(jog.size>=20)return erro('Servidor cheio.');
   if(ws.readyState!==1)return;jog.set(id,{n:nome,ws,s:null});ws.send(JSON.stringify({t:'ok',id,n:nome}))}
  catch(e){console.error(e);erro('Erro no banco de dados.')}finally{ocupado=false}});
 ws.on('close',()=>jog.delete(id))});
setInterval(()=>{if(!jog.size)return;const msg=JSON.stringify({t:'estado',l:[...jog].filter(([,j])=>j.s).map(([i,j])=>[i,j.n,j.s])});for(const j of jog.values())if(j.ws.readyState===1&&j.ws.bufferedAmount<1e5)j.ws.send(msg)},80);
setInterval(()=>{for(const w of wss.clients){if(!w.vivo){w.terminate();continue}w.vivo=false;w.ping()}},30000);
iniciaBanco().then(()=>server.listen(process.env.PORT||3000,()=>console.log('no ar'))).catch(e=>{console.error(e);process.exit(1)});
