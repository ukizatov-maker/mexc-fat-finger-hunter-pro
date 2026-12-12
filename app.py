import os,time,json,math,threading,statistics as st
from collections import deque
from urllib.request import urlopen,Request
from http.server import ThreadingHTTPServer,BaseHTTPRequestHandler
from urllib.parse import urlsplit
import websocket
L=threading.RLock()
S={'status':'Запуск','count':0,'ws_time':0,'error':'','quotes':{},'plans':{},'journal':[],'books':{},'stats':{}}
active={};meta={};volumes={};live={};history={};lastplan={};FEE=.002
def get(p):
 with urlopen(Request('https://fapi.binance.com/fapi/v1/'+p,headers={'User-Agent':'Mozilla/5.0'}),timeout=12) as r:j=json.load(r)
 return j
def num(x):return float(x or 0)
def tick(x,source):
 s=x.get('symbol');now=time.time()
 if s not in meta:return
 p=num(x.get('lastPrice'));mark=num(x.get('fairPrice'));idx=num(x.get('indexPrice'))
 if min(p,mark,idx)<=0:return
 ref=(mark+idx)/2
 with L:
  old=S['quotes'].get(s,{})
  S['quotes'][s]={'p':p,'ref':ref,'mark':mark,'index':idx,'time':now,'volume':num(x.get('amount24')),'source':source}
  if source!='WS':return
  h=history.setdefault(s,deque(maxlen=120))
  dev=(p-ref)/ref
  if not h or now-h[-1][0]>=2:h.append((now,dev))
  for j in active.get(s,[])[:]:
   if j['symbol']!=s or j['result'] not in ('PENDING','OPEN'):continue
   sign=j['sign']
   if now>j['expires']:
    j['result']='TIME' if j['result']=='OPEN' else 'NO_FILL';active[s].remove(j);continue
   if j['result']=='PENDING':
    if sign*(p-j['entry'])<=0:j.update(result='OPEN',fill_time=now)
    continue
   if sign*(p-j['sl'])<=0 or sign*(p-j['tp'])>=0:
    win=sign*(p-j['tp'])>=0
    j.update(result='TP' if win else 'SL',exit=p,closed=now);active[s].remove(j)
    k=str(j['band']);a=S['stats'].setdefault(k,{'win':0,'loss':0});a['win' if win else 'loss']+=1
  if len(h)<1 or abs(mark-idx)/ref>.01 or num(x.get('amount24'))<100000:return
  if now-lastplan.get(s,0)<2:return
  noise=st.median(abs(v) for _,v in h)
  options=[]
  for band in (2,3,5):
   a=S['stats'].get(str(band),{'win':0,'loss':0})
   score=(a['win']+2)/(a['win']+a['loss']+4)
   options.append((score,band))
  _,band=max(options,key=lambda z:(z[0],-z[1]))
  gap=max(band/100,noise*4)
  if gap>.12:return
  sign=1 if dev<=0 else -1
  if abs(dev)<gap*.4:return
  entry=ref*(1-sign*gap);tp=ref*(1-sign*gap*.15);sl=entry*(1-sign*gap*.20)
  ticksize=num(meta[s].get('priceUnit'))
  if ticksize:
   entry=round(entry/ticksize)*ticksize;tp=round(tp/ticksize)*ticksize;sl=round(sl/ticksize)*ticksize
  if entry<=0 or sign*(tp-entry)<=0 or sign*(entry-sl)<=0:return
  net=sign*(tp-entry)/entry-FEE;risk=sign*(entry-sl)/entry+FEE
  if net/risk<2:return
  j={'symbol':s,'sign':sign,'side':'LONG' if sign==1 else 'SHORT','entry':entry,'tp':tp,'sl':sl,'net':net*100,'rr':net/risk,'band':band,'created':now,'expires':now+180,'result':'PENDING','deviation':dev*100}
  S['plans'][s]=j.copy();lastplan[s]=now
  if active.get(s):return
  active.setdefault(s,[]).append(j)
  if len(S['journal'])>=1500:S['journal']=[z for z in S['journal'] if z['result'] in ('PENDING','OPEN')]+[z for z in S['journal'] if z['result'] not in ('PENDING','OPEN')][-500:]
  S['journal'].append(j)
def rest():
 while True:
  try:
   d=get('exchangeInfo')['symbols']
   with L:
    meta.update({x['symbol']:{'priceUnit':next((f['tickSize'] for f in x['filters'] if f['filterType']=='PRICE_FILTER'),0)} for x in d if x.get('quoteAsset')=='USDT' and x.get('status')=='TRADING' and x.get('contractType')=='PERPETUAL'});S['count']=len(meta)
   S['error']=''
   print('REST',len(meta),len(S['quotes']),flush=True)
  except Exception as e:S['error']=str(e)[:150]
  time.sleep(3600)
def wsloop():
 while True:
  try:
   def opened(w):S['status']='Binance WS V1.5: ожидание данных'
   def message(w,raw):
    j=json.loads(raw);d=j.get('data',j) if isinstance(j,dict) else j
    for x in d if isinstance(d,list) else [d]:
     s=x.get('s')
     if not s or not s.endswith('USDT') or '_' in s:continue
     if s not in meta:
      if x.get('e')!='markPriceUpdate':continue
      with L:
       meta[s]={'priceUnit':0};S['count']=len(meta)
     q=live.setdefault(s,{})
     if x.get('e')=='markPriceUpdate':q.update(fairPrice=x.get('p'),indexPrice=x.get('i'),mark_time=time.time())
     elif x.get('e')=='24hrMiniTicker':
      q.update(lastPrice=x.get('c'),amount24=x.get('q'),symbol=s)
      if time.time()-q.get('mark_time',0)<10:
       S['ws_time']=time.time();S['status']='Binance WS V1.5: котировки поступают';tick(q,'WS')
   def error(w,e):S['error']=str(e)[:150]
   websocket.WebSocketApp('wss://fstream.binance.com/market/stream?streams=!miniTicker@arr/!markPrice@arr@1s',on_open=opened,on_message=message,on_error=error).run_forever(ping_interval=30,ping_timeout=10)
  except Exception as e:S['error']=str(e)[:150]
  S['status']='Переподключение Binance';time.sleep(15)
def books():
 while True:
  try:
   with L:keys=sorted(S['quotes'],key=lambda s:abs(S['quotes'][s]['p']/S['quotes'][s]['ref']-1),reverse=True)[:10]
   for s in keys:
    try:
     d=get('depth?symbol='+s+'&limit=20');size=1
     rows=[(side,num(x[0]),num(x[1])*num(x[0])*size) for side in ('bids','asks') for x in d[side][:20]]
     med=st.median(x[2] for x in rows) if rows else 0
     with L:S['books'][s]={'time':time.time(),'walls':[{'side':a,'price':p,'usdt':v} for a,p,v in rows if v>=max(1000,med*5)]}
    except Exception as e:
     if getattr(e,'code',0) in (418,429):
      time.sleep(900);break
    time.sleep(2)
  except Exception:pass
  time.sleep(30)
HTML="""<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>FAT FINGER HUNTER</title><style>body{background:#101827;color:#eee;font:15px system-ui;max-width:700px;margin:auto;padding:12px}article,section,details{background:#202d40;padding:12px;border-radius:12px;margin:10px 0}small{color:#bdc8d8}.LONG{color:#62df99}.SHORT{color:#ff8888}</style><h2>BINANCE FAT FINGER HUNTER PRO V1.5</h2><section id="status"></section><h3>Предварительные лимитные уровни</h3><div id="rows"></div><h3>Оперативный мониторинг — не сигналы</h3><div id="watch"></div><details><summary>Журнал и обучение</summary><div id="stats"></div><div id="journal"></div></details><small>Только аналитика. Уровни не являются выставленными ордерами. Касание цены не доказывает исполнение. Расходы условно 0,2%. Журнал в памяти. REST и проверка стакана временно отключены из-за блокировки Binance. Список USDT perpetual формируется из потока mark price; точный шаг цены не подтверждён, уровни ориентировочные. Ошибку трейдера установить невозможно.</small><script>
const f=x=>Number(x).toLocaleString('ru-RU',{maximumSignificantDigits:9}),$=x=>document.getElementById(x);async function load(){try{let d=await(await fetch('/api')).json();$('status').textContent=d.status+' | Контрактов '+d.count+' | Котировок '+d.quotes+' | WebSocket '+(d.ws_time?Math.round(Date.now()/1000-d.ws_time)+'с назад':'нет данных')+' | '+d.error;$('rows').replaceChildren();for(let j of d.plans){let a=document.createElement('article'),b=document.createElement('b');b.className=j.side;b.textContent=j.symbol+' '+j.side+' | '+new Date(j.created*1000).toLocaleTimeString('ru-RU',{timeZone:'Europe/Minsk'});a.append(b);let tm=document.createElement('small');tm.textContent='Сигнал: '+new Date(j.created*1000).toLocaleString('ru-RU',{timeZone:'Europe/Minsk'})+' · Действует до '+new Date(j.expires*1000).toLocaleTimeString('ru-RU',{timeZone:'Europe/Minsk'})+' (Минск). Вход только при достижении лимита.';a.append(document.createElement('br'),tm);for(let [k,v] of [['Лимит',j.entry],['TP',j.tp],['SL',j.sl],['Чистый спред %',j.net],['RR',j.rr],['Отклонение %',j.deviation]]){let p=document.createElement('div');p.textContent=k+': '+f(v);a.append(p)}for(let w of j.walls||[]){let p=document.createElement('div');p.textContent='Крупная заявка '+w.side+' '+f(w.price)+' / '+f(w.usdt)+' USDT';a.append(p)}$('rows').append(a)}if(!d.plans.length)$('rows').textContent='Подтверждённых аномалий пока нет. Текущие отклонения ниже.';$('watch').replaceChildren();for(let q of d.watch||[]){let a=document.createElement('article');a.textContent=q.symbol+' | Цена '+f(q.price)+' | Ориентир '+f(q.ref)+' | Отклонение '+f(q.deviation)+'% | '+new Date(q.time*1000).toLocaleTimeString('ru-RU',{timeZone:'Europe/Minsk'});$('watch').append(a)}$('stats').textContent=Object.entries(d.stats).map(([k,v])=>k+'%: TP '+v.win+' / SL '+v.loss).join(' | ');$('journal').replaceChildren();for(let j of d.journal){let p=document.createElement('p');p.textContent=j.symbol+' '+j.side+' '+j.result+' '+f(j.entry)+' | Сигнал '+new Date(j.created*1000).toLocaleString('ru-RU',{timeZone:'Europe/Minsk'})+(j.fill_time?' | Условный вход '+new Date(j.fill_time*1000).toLocaleString('ru-RU',{timeZone:'Europe/Minsk'}):'');$('journal').append(p)}}catch(e){$('status').textContent='Ошибка связи'}}load();setInterval(load,1000)
</script></html>"""
class H(BaseHTTPRequestHandler):
 def do_HEAD(self):self.reply(False)
 def do_GET(self):self.reply(True)
 def reply(self,body):
  p=urlsplit(self.path).path
  if p=='/':d=HTML.encode();m='text/html; charset=utf-8'
  elif p=='/health':d=b'ok';m='text/plain'
  elif p=='/api':
   with L:
    now=time.time();plans=[]
    for j in S['plans'].values():
     if j['expires']<now or now-S['ws_time']>15 or now-S['quotes'].get(j['symbol'],{}).get('time',0)>15:continue
     b=S['books'].get(j['symbol'],{});plans.append({**j,'walls':b.get('walls',[]) if now-b.get('time',0)<30 else []})
    plans.sort(key=lambda j:abs(j['deviation']),reverse=True)
    watch=sorted([{'symbol':s,'price':q['p'],'ref':q['ref'],'deviation':100*(q['p']/q['ref']-1),'volume':q['volume'],'time':q['time']} for s,q in S['quotes'].items() if now-q['time']<15 and q['volume']>=100000],key=lambda q:abs(q['deviation']),reverse=True)[:20]
    d=json.dumps({'status':S['status'],'count':S['count'],'quotes':len(S['quotes']),'ws_time':S['ws_time'],'error':S['error'],'plans':plans[:30],'watch':watch,'stats':S['stats'],'journal':S['journal'][-100:][::-1]}).encode()
   m='application/json'
  else:self.send_error(404);return
  self.send_response(200);self.send_header('Content-Type',m);self.send_header('Content-Length',str(len(d)));self.send_header('Cache-Control','no-store');self.end_headers()
  if body:self.wfile.write(d)
if __name__=='__main__':
 for fn in (wsloop,):threading.Thread(target=fn,daemon=True).start()
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),H).serve_forever()
