// realtime-chat — server.js
//
// A small real-time chat server:
//  * HTTP server serves a single-file HTML client (public/index.html).
//  * WebSocket server handles rooms, nicknames, broadcast and history.
//  * Messages are persisted in SQLite (node:sqlite, built into Node 24),
//    so a client that joins a room sees the last 50 messages.
//
// Protocol (all messages are JSON):
//   Client -> server:
//     { "type": "join",    "room": "general", "nick": "Alice" }
//     { "type": "message", "text": "hello everyone" }
//        - if text starts with "/nick <name>", it changes the sender's
//          nickname instead of being broadcast as chat text.
//   Server -> client:
//     { "type": "history", "messages": [ {id, room, sender, text, ts}, ... ] }
//     { "type": "message", "sender": "Alice", "room": "general",
//       "text": "hello", "ts": 1732680000000 }
//     { "type": "notice",  "text": "Alice joined the room" }
//     { "type": "error",   "text": "room name is required" }
//
// Run:  node server.js            (defaults: port 3000, db file ./chat.db)
//       PORT=4000 CHAT_DB=/tmp/c.db node server.js

'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { WebSocketServer } = require('ws');
const { DatabaseSync } = require('node:sqlite');

const HISTORY_LIMIT = 50; // how many past messages a joining client receives
const MAX_MESSAGE_LEN = 2000;
const MAX_ROOM_LEN = 64; // room names are stored on every message row
const MAX_PAYLOAD_BYTES = 16 * 1024; // frames larger than this are rejected
// Per-client flood cap: at most this many frames inside the window;
// extra frames are dropped with an error reply, not processed.
const RATE_LIMIT_MAX = 20;
const RATE_LIMIT_WINDOW_MS = 10_000;

// Nicknames appear in join/leave/rename notices and as message senders.
// Strip control characters (newlines included) so a nick cannot forge
// extra notice lines or break the one-line sender display, then cap it.
function cleanNick(value) {
  // Non-strings (objects, numbers) are not nicknames: String({}) would
  // turn them into the literal name "[object Object]".
  if (typeof value !== 'string') return '';
  return value.replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, 32);
}

// Room names are stored on every message row and shown to clients the
// same way nicknames are, so they get the same control-character
// stripping: a room typed as "gen\neral" is the "general" room, not a
// separate invisible twin of it.
function cleanRoom(value) {
  if (typeof value !== 'string') return ''; // see cleanNick: no "[object Object]" rooms
  return value.replace(/[\u0000-\u001f\u007f]/g, '').trim();
}

// ---------------------------------------------------------------------------
// SQLite setup
// ---------------------------------------------------------------------------
function openDatabase(dbPath) {
  const db = new DatabaseSync(dbPath);
  db.exec(`
    CREATE TABLE IF NOT EXISTS messages (
      id     INTEGER PRIMARY KEY AUTOINCREMENT,
      room   TEXT NOT NULL,
      sender TEXT NOT NULL,
      body   TEXT NOT NULL,
      ts     INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_messages_room_id
      ON messages (room, id);
  `);
  return db;
}

// ---------------------------------------------------------------------------
// Chat server
// ---------------------------------------------------------------------------
function createServer({ port = 3000, dbPath = path.join(__dirname, 'chat.db') } = {}) {
  const db = openDatabase(dbPath);

  const insertMessage = db.prepare(
    'INSERT INTO messages (room, sender, body, ts) VALUES (?, ?, ?, ?)',
  );
  const selectHistory = db.prepare(
    'SELECT id, room, sender, body AS text, ts FROM messages ' +
      'WHERE room = ? ORDER BY id DESC LIMIT ?',
  );

  // room name -> Set of connected client objects
  const rooms = new Map();
  let nextClientId = 1;

  // --- HTTP: serve the demo client -----------------------------------------
  const httpServer = http.createServer((req, res) => {
    if (req.method === 'GET' && (req.url === '/' || req.url === '/index.html')) {
      const file = path.join(__dirname, 'public', 'index.html');
      fs.readFile(file, (err, data) => {
        if (err) {
          res.writeHead(500, { 'Content-Type': 'text/plain' });
          res.end('Could not read client page');
          return;
        }
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(data);
      });
      return;
    }
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found — this server only serves the chat client at /');
  });

  // --- WebSocket ------------------------------------------------------------
  // maxPayload caps a single frame at 16 KB (the ws default is ~100 MiB);
  // an oversized frame closes that one connection, never the process.
  const wss = new WebSocketServer({ server: httpServer, maxPayload: MAX_PAYLOAD_BYTES });

  function send(ws, obj) {
    if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
  }

  // Broadcast `obj` to every client in `room`, optionally skipping one client.
  function broadcast(room, obj, except = null) {
    const members = rooms.get(room);
    if (!members) return;
    for (const member of members) {
      if (member !== except) send(member.ws, obj);
    }
  }

  function joinRoom(client, room) {
    // Leave the previous room first (a client is in exactly one room).
    leaveRoom(client);
    client.room = room;
    if (!rooms.has(room)) rooms.set(room, new Set());
    rooms.get(room).add(client);
  }

  function leaveRoom(client) {
    if (!client.room) return;
    const members = rooms.get(client.room);
    if (members) {
      members.delete(client);
      if (members.size === 0) rooms.delete(client.room);
    }
    client.room = null;
  }

  // Last HISTORY_LIMIT messages of a room, oldest first.
  function getHistory(room) {
    return selectHistory.all(room, HISTORY_LIMIT).reverse();
  }

  wss.on('connection', (ws) => {
    const client = {
      ws,
      id: nextClientId++,
      nick: null, // set on join; falls back to "Guest-<id>"
      room: null,
      frameTimes: [], // timestamps of recent frames, for the rate cap
    };
    client.nick = `Guest-${client.id}`;

    // A socket-level error (e.g. an oversized frame) must never take the
    // process down with it; log it and let ws close that one connection.
    ws.on('error', (err) => {
      console.error(`websocket error from client ${client.id}: ${err.message}`);
    });

    ws.on('message', (raw) => {
      // Nothing a client sends may crash the server: any unexpected
      // failure while handling one frame is caught here, answered with
      // an error frame, and the server keeps running.
      try {
        handleMessage(raw);
      } catch (err) {
        console.error(`error handling message from client ${client.id}:`, err);
        send(ws, { type: 'error', text: 'Could not process that message' });
      }
    });

    function handleMessage(raw) {
      // Flood cap: drop frames beyond RATE_LIMIT_MAX inside the window.
      const now = Date.now();
      client.frameTimes = client.frameTimes.filter((t) => now - t < RATE_LIMIT_WINDOW_MS);
      if (client.frameTimes.length >= RATE_LIMIT_MAX) {
        send(ws, { type: 'error', text: 'Too many messages — slow down' });
        return;
      }
      client.frameTimes.push(now);

      let msg;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        send(ws, { type: 'error', text: 'Message must be valid JSON' });
        return;
      }
      // Valid JSON is not enough: null, arrays and primitives have no
      // .type to dispatch on (reading msg.type on null used to crash
      // the whole process). Only plain objects go further.
      if (msg === null || typeof msg !== 'object' || Array.isArray(msg)) {
        send(ws, { type: 'error', text: 'Message must be a JSON object' });
        return;
      }

      // --- join a room ------------------------------------------------------
      if (msg.type === 'join') {
        const room = cleanRoom(msg.room || '');
        if (!room) {
          send(ws, { type: 'error', text: 'Room name is required' });
          return;
        }
        if (room.length > MAX_ROOM_LEN) {
          send(ws, { type: 'error', text: 'Room name is too long' });
          return;
        }
        if (msg.nick && cleanNick(msg.nick)) {
          client.nick = cleanNick(msg.nick);
        }
        // Re-joining the room the client is already in (a reconnecting
        // client re-sending join, say) is not a new arrival: it still
        // gets fresh history, but the room must not see a second
        // "joined the room" notice for someone who never left.
        const alreadyInRoom = client.room === room;
        const previousRoom = client.room;
        joinRoom(client, room);
        // Switching rooms is a departure too: without this, the old room
        // never hears that the client left (only a disconnect announced
        // it), so its members keep talking to someone who is gone.
        if (previousRoom && previousRoom !== room) {
          broadcast(previousRoom, { type: 'notice', text: `${client.nick} left the room` }, client);
        }
        // Send the room's recent history to the joining client only.
        send(ws, { type: 'history', messages: getHistory(room) });
        // Tell everyone else in the room someone arrived.
        if (!alreadyInRoom) {
          broadcast(room, { type: 'notice', text: `${client.nick} joined the room` }, client);
        }
        return;
      }

      // --- chat message (or /nick command) ----------------------------------
      if (msg.type === 'message') {
        if (!client.room) {
          send(ws, { type: 'error', text: 'Join a room before sending messages' });
          return;
        }
        // Non-string text is a client bug, not a message: never broadcast
        // String({}) as "[object Object]".
        if (typeof msg.text !== 'string') {
          send(ws, { type: 'error', text: 'Message text must be a string' });
          return;
        }
        const text = msg.text.trim();
        if (!text) return; // ignore empty messages
        if (text.length > MAX_MESSAGE_LEN) {
          send(ws, { type: 'error', text: 'Message is too long' });
          return;
        }

        // "/nick <name>" changes the sender's nickname, it is not chat text.
        // A bare "/nick" (or "/nick   ", trimmed to the same) is the command
        // with its argument missing, so answer with usage instead of
        // broadcasting the command itself to the room.
        // Any whitespace separates the command from the name: "/nick\tAlice"
        // (tab from a pasted command) is the same command, not chat text.
        // The command word itself ignores letter case, so "/NICK Alice"
        // renames too instead of being broadcast to the room.
        if (/^\/nick$/i.test(text) || /^\/nick\s/i.test(text)) {
          const newNick = cleanNick(text.slice(6));
          if (!newNick) {
            send(ws, { type: 'error', text: 'Usage: /nick <name>' });
            return;
          }
          // Renaming to the name already in use is not a rename: tell the
          // sender only, instead of broadcasting "Alice is now known as
          // Alice" to the whole room.
          if (newNick === client.nick) {
            send(ws, { type: 'notice', text: `You are already known as ${newNick}` });
            return;
          }
          const oldNick = client.nick;
          client.nick = newNick;
          send(ws, { type: 'notice', text: `You are now known as ${newNick}` });
          broadcast(client.room, {
            type: 'notice',
            text: `${oldNick} is now known as ${newNick}`,
          }, client);
          return;
        }

        const ts = Date.now();
        insertMessage.run(client.room, client.nick, text, ts);
        broadcast(client.room, {
          type: 'message',
          sender: client.nick,
          room: client.room,
          text,
          ts,
        });
        return;
      }

      send(ws, { type: 'error', text: `Unknown message type: ${msg.type}` });
    }

    ws.on('close', () => {
      if (client.room) {
        broadcast(client.room, { type: 'notice', text: `${client.nick} left the room` }, client);
      }
      leaveRoom(client);
    });
  });

  // Start listening; resolves once the server is up.
  function listen() {
    return new Promise((resolve) => {
      httpServer.listen(port, () => resolve(httpServer.address().port));
    });
  }

  async function close() {
    // Close every open socket first so the HTTP server can shut down cleanly.
    for (const ws of wss.clients) ws.terminate();
    await new Promise((resolve) => httpServer.close(resolve));
    db.close();
  }

  return { httpServer, wss, db, listen, close };
}

// Run standalone: `node server.js`
if (require.main === module) {
  const port = Number(process.env.PORT || 3000);
  const dbPath = process.env.CHAT_DB || path.join(__dirname, 'chat.db');
  const server = createServer({ port, dbPath });
  server.listen().then((actualPort) => {
    console.log(`realtime-chat listening on http://localhost:${actualPort}`);
    console.log(`Open it in a browser, pick a room and a nickname, and chat.`);
    console.log(`Messages are stored in ${dbPath}`);
  });
}

module.exports = { createServer, HISTORY_LIMIT, MAX_PAYLOAD_BYTES, MAX_ROOM_LEN };
