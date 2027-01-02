# realtime-chat

A real-time chat app with rooms and persisted history — messages reach only the people in the same room, and late joiners see what was already said.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE) ![Node 24+](https://img.shields.io/badge/Node-24%2B-339933) ![ws](https://img.shields.io/badge/ws-8.23.1-000000) ![Tests: 15 passing](https://img.shields.io/badge/tests-15%20passing-brightgreen)

```text
$ npm test
✔ message sent by client A arrives at client B in the same room (81ms)
✔ a client in a different room does NOT receive the message (337ms)
✔ history is returned on join: messages survive a reconnect (275ms)
✔ /nick changes the sender name seen by others (83ms)
✔ malformed and oversized frames do not crash the server (244ms)
ℹ tests 15 · pass 15 · fail 0
```

## What it is

Group chat needs three things a bare WebSocket echo server does not provide: **rooms** (a message must reach only the people in the same room), **identity** (who said what), and **history** (someone joining late should see what was already said). This project implements all three in ~250 lines of server code. The server also serves a tiny single-file HTML client (plain JavaScript, no framework) at `http://localhost:3000/`, so the demo opens in any browser with no extra tooling.

## Quick start

Requires **Node.js 24+** (uses the built-in `node:sqlite` module).

```bash
npm install
npm start            # listens on http://localhost:3000, stores messages in ./chat.db
# or: PORT=4000 CHAT_DB=/tmp/chat.db node server.js
```

Open `http://localhost:3000/` in two browser windows, join the same room with different nicknames, and chat. Try `/nick Bob` in the message box to rename yourself, and join a different room in a third window to see that its messages stay separate. Restart the server and rejoin a room — the history is still there, because it lives in SQLite.

## Features

| Feature | What it does |
| ------- | ------------ |
| Rooms | Clients join a room by name; messages broadcast only inside the room |
| Nicknames | Pick a name on join; `/nick <name>` renames you mid-chat, seen by everyone |
| History | Joining a room replays its last 50 messages |
| Persistence | Every message stored in SQLite with timestamp, sender, and room |
| Presence | Everyone in the room sees join / leave / rename notices |
| Demo client | Single HTML page, plain JavaScript, no build step |
| Protocol | Plain JSON (`join` / `message` / `history` / `notice` / `error`); bad input gets an error reply, not a crash |

## Example session

Live check against a running server on 3 Dec 2026 (two clients in `general`, one in `random`, then a fourth client joins `general` late):

```text
$ curl -s -o /dev/null -w "GET / -> HTTP %{http_code}\n" http://127.0.0.1:3000/
GET / -> HTTP 200

B received: [{"type":"message","sender":"Alice","room":"general","text":"hello from Alice"}]
C received chat messages: []
Dave history on join: ["Alice: hello from Alice"]
```

And the message is really in the database, not just in memory:

```bash
$ node -e "const {DatabaseSync}=require('node:sqlite');
  const db=new DatabaseSync('chat.db');
  console.log(db.prepare('SELECT room,sender,body FROM messages').all())"
[ { room: 'general', sender: 'Alice', body: 'hello from Alice' } ]
```

## Tech stack

| Layer | Technology | Why |
| ----- | ---------- | --- |
| Real-time | `ws` 8.23.1 | WebSocket server |
| Storage | SQLite via `node:sqlite` | Prepared statements, no native modules |
| Client | Plain HTML + JavaScript | No framework, no build step |
| Tests | `node:test` + real `ws` clients | Tests drive a real server on a random port |

## Project structure

```text
realtime-chat/
├── server.js         # HTTP server + WebSocket server, rooms, history
├── public/
│   └── index.html    # demo client (connect, render, escape, send)
├── test/
│   └── chat.test.js  # 15 end-to-end tests with real clients
├── package.json
└── package-lock.json
```

## Testing

```bash
npm test
```

15 tests, all passing (verified 2 Jan 2027): same-room delivery, cross-room isolation, history after reconnect, `/nick` rename seen by other clients, an over-long room name is rejected without breaking the connection, and a hardening regression test — malformed frames (`null`, arrays, primitives) and an oversized frame (>16 KB) must not crash the server; control characters are stripped from nicknames so a nick cannot forge extra notice lines, and from room names so a room typed with a newline is not a separate twin of the real room; non-string room, nick and message text are rejected instead of being stringified to "[object Object]"; a bare `/nick` with no name gets a usage error instead of being broadcast to the room, `/nick` separated by a tab still renames, and `/NICK` in upper case renames instead of being broadcast, `/nick` to the current name does not broadcast a spurious rename, and re-joining the same room does not broadcast a second joined notice, and switching rooms tells the old room the client left. The tests boot a real server on a random port with a throwaway database and drive it with real `ws` clients.

## Limits

- No authentication — anyone can join any room with any nickname.
- Frames are capped at 16 KB and each client at 20 frames per 10 seconds; oversized frames close that connection, excess frames are dropped with an error reply.
- History is capped at the last 50 messages per room.
- A single server process holds the room state in memory; there is no clustering or horizontal scaling.
- Runs locally only — it is not deployed anywhere.

## Contributing

A personal project by Vinod Guruswamy. Issues and suggestions are welcome.

## License

MIT — see [LICENSE](LICENSE).
