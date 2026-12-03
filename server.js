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
