const http=require('http'),fs=require('fs'),zlib=require('zlib'),crypto=require('crypto'),{WebSocketServer}=require('ws');
const html=fs.readFileSync(__dirname+'/index.html'),gz=zlib.gzipSync(html);
const server=http.createServer((q,r)=>{if(q.url==='/health')return r.end('ok');const z=/gzip/.test(q.headers['accept-encoding']||'');
 r.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-cache',...(z?{'content-encoding':'gzip'}:{})});r.end(z?gz:html)});
/* contas: Neon (DATABASE_URL) ou arquivo local */
let db=null;const ARQ=__dirname+'/contas.json';let contas={};
async function iniciaBanco(){if(process.env.DATABASE_URL){const{Pool}=require('pg');db=new Pool({connectionString:process.env.DATABASE_URL,ssl:{rejectUnauthorized:false}});db.on('error',e=>console.error(e.message));
  await db.query('CREATE TABLE IF NOT EXISTS grau_contas(chave text PRIMARY KEY,nome text,sal text,hash text)');await db.query('ALTER TABLE grau_contas ADD COLUMN IF NOT EXISTS num text')}else try{contas=JSON.parse(fs.readFileSync(ARQ))}catch{}}
const hash=(s,sal)=>crypto.scryptSync(s,sal,32).toString('hex');
const chaveDe=h=>crypto.createHash('sha256').update('login:'+h).digest('hex');
async function numeroDe(k,c,ped){if(c.num)return c.num;
 const livre=async n=>/^9\d{8}$/.test(n)&&!(db?(await db.query('SELECT 1 FROM grau_contas WHERE num=$1',[n])).rowCount:Object.values(contas).some(x=>x.num===n));
 let n=ped;for(let i=0;i<30&&!(await livre(n));i++)n='9'+String(crypto.randomInt(1e8)).padStart(8,'0');
 c.num=n;if(db)await db.query('UPDATE grau_contas SET num=$2 WHERE chave=$1',[k,n]);else fs.writeFileSync(ARQ,JSON.stringify(contas));return n}
async function entrar(nome,senha,tk,ped){const k=nome.toLowerCase();
 let c=db?(await db.query('SELECT * FROM grau_contas WHERE chave=$1',[k])).rows[0]:Object.hasOwn(contas,k)?contas[k]:null;
 if(tk){if(!(c&&chaveDe(c.hash)===tk))return null}
 else if(!c){const sal=crypto.randomBytes(16).toString('hex');c={nome,sal,hash:hash(senha,sal)};
  if(db)await db.query('INSERT INTO grau_contas(chave,nome,sal,hash) VALUES($1,$2,$3,$4)',[k,nome,sal,c.hash]);else{contas[k]=c;fs.writeFileSync(ARQ,JSON.stringify(contas))}}
 else if(hash(senha,c.sal)!==c.hash)return null;
 return{nome:c.nome,tk:chaveDe(c.hash),num:await numeroDe(k,c,ped)}}
const wss=new WebSocketServer({server,maxPayload:8192}),jog=new Map();let prox=1;
const NUM=['x','y','z','a','l','w','p','e','v','g','f','bx','bz','ba','bv'];
function limpa(d){if(!d||!['moto','pe','voo'].includes(d.m)||!['cb','sa','fan','bmw'].includes(d.k))return null;const o={m:d.m,k:d.k,an:['danca','cair'].includes(d.an)?d.an:'auto',ro:['U','J','K','JK'].includes(d.ro)?d.ro:''};
 if(!Number.isFinite(d.t))return null;o.t=d.t;o.es=['ligada','saindo','acelerar','sustenta','corte','parando'].includes(d.es)?d.es:'off';
 for(const n of NUM){if(!Number.isFinite(d[n])||Math.abs(d[n])>1000)return null;o[n]=Math.round(d[n]*1000)/1000}return o}
wss.on('connection',ws=>{const id=prox++;let tentativas=0,ocupado=false;ws.vivo=true;ws.on('pong',()=>ws.vivo=true);ws.on('error',()=>{});
 let janela=0,bytes=0;
 ws.on('message',async(b,binario)=>{
  if(binario){if(!jog.has(id)||b.length<2||b.length%2)return;const agora=Date.now();if(agora-janela>1000){janela=agora;bytes=0}if((bytes+=b.length)>48000)return;
   const q=Buffer.alloc(4+b.length);q.writeUInt32LE(id,0);b.copy(q,4);for(const[i,j]of jog)if(i!==id&&j.ws.readyState===1&&j.ws.bufferedAmount<1e5)j.ws.send(q);return}
  let m;try{m=JSON.parse(b)}catch{return}if(!m)return;
  if(m.t==='s'){const j=jog.get(id);if(j)j.s=limpa(m.d)||j.s;return}
  if(m.t==='gp'){const j=jog.get(id);if(!j)return;const al=Number(m.alvo)|0;if(!al){j.gp=0;return}
   if(al===id||!jog.has(al)||jog.get(al).gp||[...jog.values()].some(x=>x.gp===al)){j.gp=0;return ws.send(JSON.stringify({t:'gperro',m:'Já tem alguém na garupa dessa moto.'}))}
   j.gp=al;return}
  if(m.t==='pix'){const j=jog.get(id);if(!j)return;const env=o=>ws.readyState===1&&ws.send(JSON.stringify(o)),v=Math.round(Number(m.v)*100)/100,agora=Date.now();
   if(agora-(j.pixT||0)<1500)return env({t:'pixerro',m:'Calma, espere um pouco.'});j.pixT=agora;
   if(!(v>0&&v<=1e7)||!/^9\d{8}$/.test(String(m.para)))return env({t:'pixerro',m:'Dados inválidos.'});
   const d=[...jog.values()].find(x=>x.num===m.para);if(!d||d===j||d.ws.readyState!==1)return env({t:'pixerro',m:'Jogador não encontrado ou offline.'});
   d.ws.send(JSON.stringify({t:'pixrec',de:j.n,v}));return env({t:'pixok',para:d.n,v})}
  if(m.t!=='login'||ocupado||jog.has(id))return;ocupado=true;
  const erro=t=>ws.send(JSON.stringify({t:'erro',m:t}));
  try{const n=String(m.n||'').trim(),s=String(m.s||''),tk=typeof m.tk==='string'?m.tk:'';
   if(++tentativas>5)return ws.close();
   if(!/^[\p{L}\p{N}_ ]{2,16}$/u.test(n)||(!tk&&(s.length<4||s.length>32)))return erro('Nome ou senha inválidos.');
   const c=await entrar(n,s,tk,String(m.num||''));if(!c)return erro(tk?'Entre de novo com nome e senha.':'Senha errada para esse nome.');const nome=c.nome;
   for(const[i,j]of jog)if(j.n===nome){jog.delete(i);j.ws.send(JSON.stringify({t:'erro',m:'Sua conta entrou em outro aparelho.'}));j.ws.close()}
   if(jog.size>=20)return erro('Servidor cheio.');
   if(ws.readyState!==1)return;jog.set(id,{n:nome,ws,s:null,num:c.num});ws.send(JSON.stringify({t:'ok',id,n:nome,tk:c.tk,num:c.num}))}
  catch(e){console.error(e);erro('Erro no banco de dados.')}finally{ocupado=false}});
 ws.on('close',()=>{jog.delete(id);for(const j of jog.values())if(j.gp===id)j.gp=0})});
setInterval(()=>{if(!jog.size)return;const msg=JSON.stringify({t:'estado',l:[...jog].filter(([,j])=>j.s).map(([i,j])=>[i,j.n,j.s,j.gp||0])});for(const j of jog.values())if(j.ws.readyState===1&&j.ws.bufferedAmount<1e5)j.ws.send(msg)},50);
setInterval(()=>{for(const w of wss.clients){if(!w.vivo){w.terminate();continue}w.vivo=false;w.ping()}},30000);
iniciaBanco().then(()=>server.listen(process.env.PORT||3000,()=>console.log('no ar'))).catch(e=>{console.error(e);process.exit(1)});
