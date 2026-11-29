import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import http from 'node:http';
import { Server } from 'socket.io';
import { createClient } from '@supabase/supabase-js';
import { Chess } from 'chess.js';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';

const required=['SUPABASE_URL','SUPABASE_ANON_KEY','SUPABASE_SERVICE_ROLE_KEY','OWNER_EMAIL'];
const backendConfigured=required.every(k=>Boolean(process.env[k]));
const missing=required.filter(k=>!process.env[k]);
if (!backendConfigured) console.warn(`Grandmaster Chess is starting in guest/local-play mode. Configure these Render environment variables to enable accounts and online multiplayer: ${missing.join(', ')}`);
const supabase=backendConfigured?createClient(process.env.SUPABASE_URL,process.env.SUPABASE_SERVICE_ROLE_KEY,{auth:{autoRefreshToken:false,persistSession:false}}):null;
const authClient=backendConfigured?createClient(process.env.SUPABASE_URL,process.env.SUPABASE_ANON_KEY,{auth:{autoRefreshToken:false,persistSession:false}}):null;
const app=express(); const server=http.createServer(app);
app.use(cors({origin:process.env.APP_ORIGIN?.split(',')||false})); app.use(express.json());
const __dirname=path.dirname(fileURLToPath(import.meta.url));
app.use(express.static(path.join(__dirname,'../public')));
app.get('/api/health',(_,res)=>res.json({ok:true,service:'Grandmaster Chess'}));
app.get('/api/config',(_,res)=>res.json({supabaseUrl:backendConfigured?process.env.SUPABASE_URL:null,supabaseAnonKey:backendConfigured?process.env.SUPABASE_ANON_KEY:null,backendConfigured}));
async function userFromToken(token){ if(!authClient||!token) return null; const {data,error}=await authClient.auth.getUser(token); return error?null:data.user; }
async function requireUser(req,res,next){if(!backendConfigured)return res.status(503).json({error:'Accounts and online play are not configured yet'});const token=(req.headers.authorization||'').replace(/^Bearer /,'');const user=await userFromToken(token);if(!user)return res.status(401).json({error:'Sign in required'});req.user=user;next();}
app.get('/api/me',requireUser,async(req,res)=>{const {data,error}=await supabase.from('profiles').select('id,username,display_name,avatar_url,role,ratings(*)').eq('id',req.user.id).single();if(error)return res.status(500).json({error:error.message});res.json(data);});
app.get('/api/owner/check',requireUser,async(req,res)=>{const {data,error}=await supabase.from('profiles').select('role').eq('id',req.user.id).single();if(error||data?.role!=='owner'||req.user.email?.toLowerCase()!==process.env.OWNER_EMAIL.toLowerCase())return res.status(403).json({error:'Owner access denied'});res.json({owner:true});});
app.get('/api/leaderboard/:mode',async(req,res)=>{if(!supabase)return res.status(503).json({error:'Accounts and ratings are not configured yet'});const mode=req.params.mode;if(!['bullet','blitz','rapid','classical'].includes(mode))return res.status(400).json({error:'Invalid time control'});const {data,error}=await supabase.from('ratings').select('rating,games,wins,profiles(username,display_name)').eq('time_control',mode).order('rating',{ascending:false}).limit(100);if(error)return res.status(500).json({error:error.message});res.json(data);});

const io=new Server(server,{cors:{origin:process.env.APP_ORIGIN?.split(',')||false}});
const games=new Map(); const queue=[]; const socketsByUser=new Map();
io.use(async(socket,next)=>{try{if(!authClient)return next(new Error('Online play is not configured yet'));const user=await userFromToken(socket.handshake.auth?.token);if(!user)return next(new Error('Authentication required'));socket.user=user;next();}catch{next(new Error('Authentication failed'));}});
function emitState(room){const g=games.get(room);if(!g)return;io.to(room).emit('game:state',{fen:g.chess.fen(),pgn:g.chess.pgn(),turn:g.chess.turn(),over:g.chess.isGameOver(),check:g.chess.isCheck(),players:g.players});}
io.on('connection',socket=>{
  socketsByUser.set(socket.user.id,socket.id);
  socket.on('queue:join',({timeControl='rapid'}={})=>{if(!['bullet','blitz','rapid','classical'].includes(timeControl))return;for(let i=queue.length-1;i>=0;i--)if(queue[i].userId===socket.user.id)queue.splice(i,1);const idx=queue.findIndex(x=>x.timeControl===timeControl&&x.userId!==socket.user.id);if(idx<0){queue.push({userId:socket.user.id,socketId:socket.id,timeControl});socket.emit('queue:waiting');return;}const opponent=queue.splice(idx,1)[0];const room=`game-${randomUUID()}`;const chess=new Chess();games.set(room,{chess,timeControl,players:{white:opponent.userId,black:socket.user.id},sockets:{white:opponent.socketId,black:socket.id}});const other=io.sockets.sockets.get(opponent.socketId);other?.join(room);socket.join(room);other?.emit('game:started',{room,players:{white:opponent.userId,black:socket.user.id},color:'w',timeControl,fen:chess.fen()});socket.emit('game:started',{room,players:{white:opponent.userId,black:socket.user.id},color:'b',timeControl,fen:chess.fen()});});
  socket.on('game:move',async({room,from,to,promotion='q'}={})=>{const g=games.get(room);if(!g)return;const color=g.players.white===socket.user.id?'w':g.players.black===socket.user.id?'b':null;if(!color||g.chess.turn()!==color)return;try{const move=g.chess.move({from,to,promotion});if(!move)return socket.emit('game:illegal');emitState(room);if(g.chess.isGameOver())await finishGame(room,g);}catch{socket.emit('game:illegal');}});
  socket.on('disconnect',()=>{if(socketsByUser.get(socket.user.id)===socket.id)socketsByUser.delete(socket.user.id);for(let i=queue.length-1;i>=0;i--)if(queue[i].socketId===socket.id)queue.splice(i,1);});
});
async function finishGame(room,g){const result=g.chess.isDraw()?'draw':g.chess.turn()==='w'?'black_win':'white_win';const {error}=await supabase.from('games').insert({white_id:g.players.white,black_id:g.players.black,result,time_control:g.timeControl,pgn:g.chess.pgn(),final_fen:g.chess.fen(),rated:true});if(error)console.error('Could not save game',error.message);io.to(room).emit('game:finished',{result,pgn:g.chess.pgn()});games.delete(room);}
const port=Number(process.env.PORT||3000);server.listen(port,()=>console.log(`Grandmaster Chess server listening on ${port}`));
