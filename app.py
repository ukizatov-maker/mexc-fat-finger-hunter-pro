import os,time,json,math,threading,statistics as st
from collections import deque
from urllib.request import urlopen,Request
from http.server import ThreadingHTTPServer,BaseHTTPRequestHandler
from urllib.parse import urlsplit
import websocket
L=threading.RLock()
S={'status':'Запуск','count':0,'ws_time':0,'error':'','quotes':{},'plans':{},'journal':[],'books':{},'stats':{}}
meta={};volumes={};live={};history={};lastplan={};FEE=.002
def get(p):
 with urlopen(Request('https://fapi.binance.com/fapi/v1/'+p,headers={'User-Agent':'Mozilla/5.0'}),timeout=12) as r:j=json.load(r)
 return j
def num(x):return float(x or 0)
P={'balance':1000.,'positions':{},'closed':[],'fees':0.,'peak':1000.,'dd':0.,'day':'','start':1000.}
P['curve']=[]
P['events']=[]
P['storage_error']=''
PAPER_PATH=os.environ.get('PAPER_PATH','paper_state.json')
try:
 with open(PAPER_PATH) as fp:P.update(json.load(fp))
except FileNotFoundError:pass
except Exception as e:P['storage_error']=str(e)
def save_paper():
 try:
  with open(PAPER_PATH+'.tmp','w') as fp:json.dump(P,fp)
  os.replace(PAPER_PATH+'.tmp',PAPER_PATH)
 except Exception as e:P['storage_error']=str(e)
def equity():
 return P['balance']+sum(z['qty']*z['sign']*(z['last']-z['entry']) for z in P['positions'].values())
def paper_tick(s,p,now):
 day=time.strftime('%Y-%m-%d',time.gmtime(now))
 if day!=P['day']:P.update(day=day,start=equity())
 z=P['positions'].get(s)
 if z:
  z['last']=p
  sign=z['sign']
  if sign*(p-z['sl'])<=0 or sign*(p-z['tp'])>=0 or now>=z['expires']:
   reason='SL' if sign*(p-z['sl'])<=0 else 'TP' if sign*(p-z['tp'])>=0 else 'TIME'
   ex=p*(1-sign*.0005)
   fee=z['qty']*ex*.0005
   gross=z['qty']*sign*(ex-z['entry'])
   P['balance']+=gross-fee;P['fees']+=fee
   P['closed'].append(dict(z,exit=ex,pnl=gross-fee-z['fee'],reason=reason,closed=now))
   del P['positions'][s]
   save_paper()
 elif equity()>P['start']*.98:
  for j in S['journal']:
   if j['symbol']!=s or j['result']!='PENDING' or j.get('paper_seen') or now>=j['expires']:continue
   sign=j['sign'];entry=j['entry']
   if sign*(p-entry)>=0:continue
   j['paper_seen']=True
   if sign*(p-j['sl'])<=0:continue
   free=max(0,min(P['balance'],equity())-sum(z['qty']*z['entry'] for z in P['positions'].values()))
   qty=min(equity()*.01/(abs(entry-j['sl'])+entry*.0015),free/(entry*1.0005),equity()*.25/entry)
   if qty<=0:continue
   fee=qty*entry*.0005
   P['balance']-=fee;P['fees']+=fee
   P['positions'][s]=dict(j,qty=qty,fee=fee,last=p,opened=now,expires=now+180)
   j['paper_status']='OPEN';save_paper()
   break
 e=equity()
 if not P['curve'] or now-P['curve'][-1][0]>=30:
  P['curve'].append([now,e]);P['curve']=P['curve'][-20160:];save_paper()
 P['peak']=max(P['peak'],e);P['dd']=max(P['dd'],100*(P['peak']-e)/P['peak'])
def paper_summary(now):
 e=equity();closed=P['closed'];wins=sum(z['pnl']>0 for z in closed);tokens={}
 for z in closed:
  a=tokens.setdefault(z['symbol'],{'count':0,'pnl':0});a['count']+=1;a['pnl']+=z['pnl']
 return dict(curve=P['curve'][-1440:],storage_error=P['storage_error'],signals=len(P['events']),events=P['events'][-50:][::-1],reserved=sum(z['qty']*z['entry'] for z in P['positions'].values()),balance=P['balance'],equity=e,pnl=e-1000,roi=(e-1000)/10,fees=P['fees'],drawdown=P['dd'],wins=wins,losses=sum(z['pnl']<0 for z in closed),count=len(closed),winrate=100*wins/len(closed) if closed else 0,paused=e<=P['start']*.98,periods={str(d):sum(z['pnl'] for z in closed if z['closed']>=now-d*86400) for d in (1,7,30)},tokens=tokens,opened=list(P['positions'].values()),closed=closed[-50:][::-1])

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
  paper_tick(s,p,now)
  for j in S['journal']:
   if j['symbol']!=s or j['result'] not in ('PENDING','OPEN'):continue
   sign=j['sign']
   if now>j['expires']:
    j['result']='TIME' if j['result']=='OPEN' else 'NO_FILL';continue
   if j['result']=='PENDING':
    if sign*(p-j['entry'])<0:j.update(result='OPEN',fill_time=now)
    continue
   if sign*(p-j['sl'])<=0 or sign*(p-j['tp'])>=0:
    win=sign*(p-j['tp'])>=0
    j.update(result='TP' if win else 'SL',exit=p,closed=now)
    k=str(j['band']);a=S['stats'].setdefault(k,{'win':0,'loss':0});a['win' if win else 'loss']+=1
  if len(h)<3 or abs(mark-idx)/ref>.01 or num(x.get('amount24'))<100000:return
  if now-lastplan.get(s,0)<10 or any(j['symbol']==s and j['result'] in ('PENDING','OPEN') for j in S['journal']):return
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
  if len(S['journal'])>=1500:S['journal']=[z for z in S['journal'] if z['result'] in ('PENDING','OPEN')]+[z for z in S['journal'] if z['result'] not in ('PENDING','OPEN')][-500:]
  S['journal'].append(j)
  P['events'].append(dict(j));P['events']=P['events'][-2000:];save_paper()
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
   def opened(w):S['status']='Binance WS V1.3: ожидание данных'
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
       S['ws_time']=time.time();S['status']='Binance WS V1.3: котировки поступают';tick(q,'WS')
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
HTML="""<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>FAT FINGER HUNTER</title><style>body{background:#101827;color:#eee;font:15px system-ui;max-width:700px;margin:auto;padding:12px}article,section,details{background:#202d40;padding:12px;border-radius:12px;margin:10px 0}small{color:#bdc8d8}.LONG{color:#62df99}.SHORT{color:#ff8888}</style><h2>BINANCE FAT FINGER HUNTER PRO V1.4</h2><section id="status"></section><h3>Виртуальный депозит 1000 USDT</h3><section id="paper"></section><section><b>Движение капитала</b><svg id="curve" viewBox="0 0 320 100" width="100%" height="120"></svg><div id="paperstate"></div></section><details><summary>Виртуальные сделки и токены</summary><div id="paperlog"></div></details><small>Симуляция x1, риск до 1%, дневной порог 2%, комиссия 0,05% за сторону, проскальзывание выхода 0,05%, без funding. Исполнение условное, локальное сохранение; Render Free может удалить данные при перезапуске или деплое.</small><h3>Предварительные лимитные уровни</h3><div id="rows"></div><details><summary>Журнал и обучение</summary><div id="stats"></div><div id="journal"></div></details><small>Только аналитика. Уровни не являются выставленными ордерами. Касание цены не доказывает исполнение. Расходы условно 0,2%. Журнал в памяти. REST и проверка стакана временно отключены из-за блокировки Binance. Список USDT perpetual формируется из потока mark price; точный шаг цены не подтверждён, уровни ориентировочные. Ошибку трейдера установить невозможно.</small><script>
const f=x=>Number(x).toLocaleString('ru-RU',{maximumSignificantDigits:9}),$=x=>document.getElementById(x);async function load(){try{let d=await(await fetch('/api')).json();$('status').textContent=d.status+' | Контрактов '+d.count+' | Котировок '+d.quotes+' | WebSocket '+(d.ws_time?Math.round(Date.now()/1000-d.ws_time)+'с назад':'нет данных')+' | '+d.error;let v=d.paper;let pts=v.curve||[],svg=$('curve');svg.replaceChildren();if(pts.length){let ys=pts.map(x=>x[1]),lo=Math.min(1000,...ys),hi=Math.max(1000,...ys),line=document.createElementNS('http://www.w3.org/2000/svg','polyline');line.setAttribute('points',pts.map((x,i)=>(5+310*i/Math.max(1,pts.length-1))+','+(95-90*(x[1]-lo)/Math.max(.01,hi-lo))).join(' '));line.setAttribute('fill','none');line.setAttribute('stroke',v.equity>=1000?'#62df99':'#ff8888');line.setAttribute('stroke-width','2');svg.append(line)}$('paperstate').textContent='Свободный капитал: '+f(v.balance-v.reserved)+' | Открыто: '+v.opened.length+' | Сигналов: '+v.signals+' | '+(v.storage_error?'Ошибка сохранения: '+v.storage_error:'Локальный журнал')+' | '+(d.ws_time&&Date.now()/1000-d.ws_time<10?'Котировки актуальны':'Нет свежих котировок');$('paper').textContent='Баланс: '+f(v.balance)+' USDT | Капитал: '+f(v.equity)+' | PnL: '+f(v.pnl)+' USDT ('+f(v.roi)+'%) | Сделки: '+v.count+' | TP/прибыль: '+v.wins+' | Убыток: '+v.losses+' | Win rate: '+f(v.winrate)+'% | Комиссии: '+f(v.fees)+' | Просадка: '+f(v.drawdown)+'% | 24ч/7д/30д: '+[1,7,30].map(k=>f(v.periods[k])).join(' / ')+(v.paused?' | Новые входы остановлены':'');$('paperlog').replaceChildren();for(let z of [...v.opened,...v.closed]){let p=document.createElement('p');p.textContent=z.symbol+' '+z.side+' '+(z.reason||'OPEN')+' | Вход '+f(z.entry)+' | PnL '+f(z.pnl??(z.qty*z.sign*(z.last-z.entry)-z.fee));$('paperlog').append(p)}for(let j of v.events){let p=document.createElement('p');p.textContent=new Date(j.created*1000).toLocaleString()+' | Сигнал '+j.symbol+' '+j.side+' | лимит '+f(j.entry)+' | TP '+f(j.tp)+' | SL '+f(j.sl);$('paperlog').append(p)}for(let [s,t] of Object.entries(v.tokens)){let p=document.createElement('p');p.textContent=s+' | '+t.count+' | '+f(t.pnl)+' USDT';$('paperlog').append(p)};$('rows').replaceChildren();for(let j of d.plans){let a=document.createElement('article'),b=document.createElement('b');b.className=j.side;b.textContent=j.symbol+' '+j.side+' | '+new Date(j.created*1000).toLocaleTimeString('ru-RU',{timeZone:'Europe/Minsk',hour12:false})+' (Минск)';a.append(b);for(let [k,v] of [['Лимит',j.entry],['TP',j.tp],['SL',j.sl],['Чистый спред %',j.net],['RR',j.rr],['Отклонение %',j.deviation]]){let p=document.createElement('div');p.textContent=k+': '+f(v);a.append(p)}for(let w of j.walls||[]){let p=document.createElement('div');p.textContent='Крупная заявка '+w.side+' '+f(w.price)+' / '+f(w.usdt)+' USDT';a.append(p)}$('rows').append(a)}if(!d.plans.length)$('rows').textContent='Ожидание свежих данных';$('stats').textContent=Object.entries(d.stats).map(([k,v])=>k+'%: TP '+v.win+' / SL '+v.loss).join(' | ');$('journal').replaceChildren();for(let j of d.journal){let p=document.createElement('p');p.textContent=j.symbol+' '+j.side+' '+j.result+' '+f(j.entry);$('journal').append(p)}}catch(e){$('status').textContent='Ошибка связи'}}load();setInterval(load,1000)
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
     if j['expires']<now or now-S['ws_time']>5 or now-S['quotes'].get(j['symbol'],{}).get('time',0)>5:continue
     b=S['books'].get(j['symbol'],{});plans.append({**j,'walls':b.get('walls',[]) if now-b.get('time',0)<30 else []})
    plans.sort(key=lambda j:abs(j['deviation']),reverse=True)
    d=json.dumps({'status':S['status'],'count':S['count'],'quotes':len(S['quotes']),'ws_time':S['ws_time'],'error':S['error'],'paper':paper_summary(now),'plans':plans[:30],'stats':S['stats'],'journal':S['journal'][-100:][::-1]}).encode()
   m='application/json'
  else:self.send_error(404);return
  self.send_response(200);self.send_header('Content-Type',m);self.send_header('Content-Length',str(len(d)));self.send_header('Cache-Control','no-store');self.end_headers()
  if body:self.wfile.write(d)
if __name__=='__main__':
 for fn in (wsloop,):threading.Thread(target=fn,daemon=True).start()
 ThreadingHTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),H).serve_forever()
