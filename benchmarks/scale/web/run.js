const {chromium}=require('playwright-core');const [,,mode,panels='50',buckets='400',limit='45',vh='1000']=process.argv;
(async()=>{const b=await chromium.launch({executablePath:'/usr/bin/chromium',headless:false,args:['--headless=new','--enable-gpu','--ignore-gpu-blocklist','--enable-precise-memory-info','--disable-frame-rate-limit','--js-flags=--max-old-space-size=8192']});
const p=await b.newPage({viewport:{width:1640,height:+vh}});p.on('crash',()=>{console.log(JSON.stringify({mode,crashed:true}));process.exit()});
const t=Date.now();await p.goto(`http://127.0.0.1:18200/page.html?mode=${mode}&panels=${panels}&buckets=${buckets}&frames=${mode.startsWith('plotly')||mode=='uplotraw'?5:60}`);
try{await p.waitForFunction('window.R',null,{timeout:limit*1000});console.log(panels,JSON.stringify(await p.evaluate('R')));await p.screenshot({path:`shot-${mode}-${panels}.png`,timeout:8000}).catch(()=>{})}catch(e){console.log(panels,JSON.stringify({mode,gaveUpAfterSeconds:(Date.now()-t)/1000}))}
await b.close().catch(()=>{});process.exit()})();
