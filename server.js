'use strict';
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');

const ROOT = path.join(__dirname, 'public');
const PORT = Number(process.env.PORT || 3000);
const MAX_PLAYERS = 8;
const PACKAGE_SPOTS = [[-400,0],[0,400],[400,800],[800,400],[400,-400]];
const rooms = new Map();
const mime = { '.html':'text/html; charset=utf-8','.js':'text/javascript; charset=utf-8','.css':'text/css; charset=utf-8','.png':'image/png','.svg':'image/svg+xml','.ico':'image/x-icon' };
const safeName = s => String(s || 'Игрок').replace(/[<>\u0000-\u001f]/g,'').trim().slice(0,16) || 'Игрок';
const safeRoom = s => String(s || 'ГОРОД').toUpperCase().replace(/[^A-Z0-9_-]/g,'').slice(0,12) || 'ГОРОД';
const send = (ws, data) => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); };
function broadcast(room, data, except = null) {
  const packet = JSON.stringify(data);
  for (const p of room.players.values()) if (p.ws !== except && p.ws.readyState === WebSocket.OPEN) p.ws.send(packet);
}
function roomFor(code) {
  let room = rooms.get(code);
  if (!room) { room = { players:new Map(), collected:new Set() }; rooms.set(code, room); }
  return room;
}
const server = http.createServer((req,res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/healthz') { res.writeHead(200,{'content-type':'text/plain'});res.end('ok');return; }
  let pathname;
  try { pathname = decodeURIComponent(url.pathname); } catch { res.writeHead(400);res.end('Bad path');return; }
  if (pathname === '/') pathname = '/index.html';
  const file = path.resolve(ROOT, '.' + pathname);
  if (!file.startsWith(ROOT + path.sep) && file !== path.join(ROOT,'index.html')) { res.writeHead(403);res.end('Forbidden');return; }
  fs.readFile(file,(err,body)=>{
    if(err){res.writeHead(404,{'content-type':'text/plain; charset=utf-8'});res.end('Not found');return;}
    res.writeHead(200,{'content-type':mime[path.extname(file)]||'application/octet-stream','cache-control':'no-store','x-content-type-options':'nosniff'});res.end(body);
  });
});
const wss = new WebSocketServer({ noServer:true, maxPayload:16*1024, perMessageDeflate:false });
server.on('upgrade',(req,socket,head)=>{
  const pathname = new URL(req.url,'http://localhost').pathname;
  if(pathname !== '/ws'){socket.destroy();return;}
  wss.handleUpgrade(req,socket,head,ws=>wss.emit('connection',ws,req));
});
wss.on('connection',(ws,req)=>{
  const params = new URL(req.url,'http://localhost').searchParams;
  const code = safeRoom(params.get('room'));
  const room = roomFor(code);
  if(room.players.size >= MAX_PLAYERS){send(ws,{type:'roomFull'});ws.close(1008,'Room full');return;}
  const player = { id:randomUUID(), name:safeName(params.get('name')), ws, state:{x:3,z:0,yaw:0,inCar:false}, lastStateAt:0, alive:true, room:code };
  const others = [...room.players.values()].map(({id,name,state})=>({id,name,state}));
  room.players.set(player.id,player);ws.player=player;
  send(ws,{type:'welcome',id:player.id,players:others,collected:[...room.collected]});
  broadcast(room,{type:'playerJoined',player:{id:player.id,name:player.name,state:player.state}},ws);
  ws.on('pong',()=>{player.alive=true;});
  ws.on('message',(buffer)=>{
    let msg;try{msg=JSON.parse(buffer.toString());}catch{return;}
    if(!msg||typeof msg!=='object')return;
    if(msg.type==='state'){
      const now=Date.now();if(now-player.lastStateAt<60)return;player.lastStateAt=now;
      const s=msg.state||{};const x=Number(s.x),z=Number(s.z),yaw=Number(s.yaw);
      if(!Number.isFinite(x)||!Number.isFinite(z)||!Number.isFinite(yaw))return;
      player.state={x:Math.max(-1100,Math.min(1100,x)),z:Math.max(-1100,Math.min(1100,z)),yaw:((yaw+Math.PI)%(Math.PI*2)+Math.PI*2)%(Math.PI*2)-Math.PI,inCar:!!s.inCar};
      broadcast(room,{type:'playerState',player:{id:player.id,name:player.name,state:player.state}},ws);return;
    }
    if(msg.type==='collect'){
      const index=Number(msg.index);
      if(!Number.isInteger(index)||index<0||index>=PACKAGE_SPOTS.length||room.collected.has(index)){send(ws,{type:'collectRejected',index});return;}
      const [x,z]=PACKAGE_SPOTS[index];
      if(Math.hypot(player.state.x-x,player.state.z-z)>12){send(ws,{type:'collectRejected',index});return;}
      room.collected.add(index);broadcast(room,{type:'package',index});return;
    }
  });
  ws.on('close',()=>{room.players.delete(player.id);broadcast(room,{type:'playerLeft',id:player.id});if(room.players.size===0)rooms.delete(code);});
  ws.on('error',()=>{});
});
const heartbeat=setInterval(()=>{for(const ws of wss.clients){if(ws.player&&!ws.player.alive){ws.terminate();continue;}if(ws.player)ws.player.alive=false;ws.ping();}},30000);
server.on('close',()=>clearInterval(heartbeat));
server.listen(PORT,'0.0.0.0',()=>console.log(`Район 77 online listening on ${PORT}`));
