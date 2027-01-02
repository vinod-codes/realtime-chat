// Tests for realtime-chat.
// Run: npm test
// Spins up a real server on a random port with a throwaway SQLite file,
// then drives it with real WebSocket clients (ws package).

'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const WebSocket = require('ws');
const { createServer } = require('../server');

// Wait until `predicate()` returns true, or fail after `timeoutMs`.
async function waitFor(predicate, timeoutMs = 3000, label = 'condition') {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

// Open a client, join a room, and collect every message it receives.
async function connectClient(port, room, nick) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}`);
  const received = [];
  await new Promise((resolve, reject) => {
    ws.once('open', resolve);
    ws.once('error', reject);
  });
  ws.on('message', (raw) => received.push(JSON.parse(raw.toString())));
  ws.send(JSON.stringify({ type: 'join', room, nick }));
  return { ws, received };
}

// Fresh server + temp db per test, cleaned up afterwards.
async function withServer(t, fn) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'realtime-chat-test-'));
  const dbPath = path.join(dir, 'test.db');
  const server = createServer({ port: 0, dbPath });
  const port = await server.listen();
  t.after(async () => {
    await server.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });
  await fn(port);
}

test('message sent by client A arrives at client B in the same room', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const b = await connectClient(port, 'general', 'Bob');
    // Wait for both joins to settle (history frames received).
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');

    a.ws.send(JSON.stringify({ type: 'message', text: 'hello Bob' }));

    await waitFor(
      () => b.received.some((m) => m.type === 'message' && m.text === 'hello Bob'),
      3000,
      "B receives Alice's message",
    );
    const delivered = b.received.find((m) => m.type === 'message' && m.text === 'hello Bob');
    assert.equal(delivered.sender, 'Alice');
    assert.equal(delivered.room, 'general');
    assert.equal(typeof delivered.ts, 'number');

    a.ws.close();
    b.ws.close();
  });
});

test('a client in a different room does NOT receive the message', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const c = await connectClient(port, 'other-room', 'Carol');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    await waitFor(() => c.received.some((m) => m.type === 'history'), 3000, 'C history');

    a.ws.send(JSON.stringify({ type: 'message', text: 'secret for general only' }));
    // Give the server time to (not) deliver, then assert nothing arrived.
    await new Promise((r) => setTimeout(r, 300));
    const leaked = c.received.filter(
      (m) => m.type === 'message' && m.text === 'secret for general only',
    );
    assert.equal(leaked.length, 0, 'message leaked into another room');

    a.ws.close();
    c.ws.close();
  });
});

test('history is returned on join: messages survive a reconnect', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    a.ws.send(JSON.stringify({ type: 'message', text: 'first message' }));
    a.ws.send(JSON.stringify({ type: 'message', text: 'second message' }));
    await new Promise((r) => setTimeout(r, 200));
    a.ws.close();

    // A fresh client joins the same room and should get both messages back.
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');
    const history = b.received.find((m) => m.type === 'history').messages;
    const texts = history.map((m) => m.text);
    assert.ok(texts.includes('first message'), 'history contains first message');
    assert.ok(texts.includes('second message'), 'history contains second message');
    assert.ok(history.every((m) => m.sender === 'Alice' && m.room === 'general'));

    b.ws.close();
  });
});

test('/nick changes the sender name seen by others', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');

    a.ws.send(JSON.stringify({ type: 'message', text: '/nick Alicia' }));
    // The rename notice goes to B; then a message from A shows the new name.
    await waitFor(
      () => b.received.some((m) => m.type === 'notice' && m.text.includes('Alicia')),
      3000,
      'rename notice',
    );
    a.ws.send(JSON.stringify({ type: 'message', text: 'hi with new name' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'message' && m.sender === 'Alicia'),
      3000,
      'message under new nick',
    );

    a.ws.close();
    b.ws.close();
  });
});

test('an over-long room name is rejected and the client can still join normally', async (t) => {
  await withServer(t, async (port) => {
    const { MAX_ROOM_LEN } = require('../server');
    const a = await connectClient(port, 'x'.repeat(MAX_ROOM_LEN + 1), 'Alice');
    await waitFor(
      () => a.received.some((m) => m.type === 'error' && m.text === 'Room name is too long'),
      3000,
      'room-too-long error',
    );
    // The rejected join must not have put the client in a room.
    assert.equal(a.received.some((m) => m.type === 'history'), false);

    // The same connection can still join a normal room and chat.
    a.ws.send(JSON.stringify({ type: 'join', room: 'general', nick: 'Alice' }));
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'history after valid join');
    a.ws.send(JSON.stringify({ type: 'message', text: 'in a real room now' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'message' && m.text === 'in a real room now'),
      3000,
      'message after valid join',
    );

    // A room name exactly at the limit is accepted.
    const b = await connectClient(port, 'y'.repeat(MAX_ROOM_LEN), 'Bob');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'history at the limit');

    a.ws.close();
    b.ws.close();
  });
});

test('malformed and oversized frames do not crash the server', async (t) => {
  await withServer(t, async (port) => {
    const { MAX_PAYLOAD_BYTES } = require('../server');
    const a = await connectClient(port, 'general', 'Alice');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');

    // Frames that are valid JSON but not objects. `null` used to crash
    // the whole process (msg.type on null). Each must get an error reply.
    for (const frame of ['null', '[1,2,3]', '"hello"', '42', 'true']) {
      const before = a.received.filter((m) => m.type === 'error').length;
      a.ws.send(frame);
      await waitFor(
        () => a.received.filter((m) => m.type === 'error').length > before,
        3000,
        `error reply for frame ${frame}`,
      );
    }

    // The same connection still works afterwards.
    a.ws.send(JSON.stringify({ type: 'message', text: 'still alive' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'message' && m.text === 'still alive'),
      3000,
      'normal message after malformed frames',
    );

    // An oversized frame (> maxPayload) closes that one connection...
    const b = await connectClient(port, 'general', 'Bob');
    b.ws.on('error', () => {}); // the close below may surface as an error
    const closed = new Promise((resolve) => b.ws.once('close', resolve));
    b.ws.send('x'.repeat(MAX_PAYLOAD_BYTES + 1024));
    const closeCode = await Promise.race([
      closed,
      new Promise((_, reject) => setTimeout(() => reject(new Error('oversized frame did not close the connection')), 3000)),
    ]);
    assert.equal(closeCode, 1009, 'oversized frame closes with 1009 (message too big)');

    // ...and the server is still up for everyone else.
    const c = await connectClient(port, 'general', 'Carol');
    await waitFor(() => c.received.some((m) => m.type === 'history'), 3000, 'C history after oversized frame');
    c.ws.send(JSON.stringify({ type: 'message', text: 'server survived' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'message' && m.text === 'server survived'),
      3000,
      'A receives message after oversized frame',
    );

    a.ws.close();
    c.ws.close();
  });
});

test('control characters are stripped from nicknames', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    const b = await connectClient(port, 'general', 'Bob\nMallory joined the room');
    await waitFor(
      () => a.received.some((m) => m.type === 'notice' && m.text.includes('joined')),
      3000, 'join notice',
    );
    const notice = a.received.find((m) => m.type === 'notice');
    assert.equal(notice.text, 'BobMallory joined the room joined the room');
    assert.ok(!notice.text.includes('\n'));
    // /nick is cleaned the same way.
    b.ws.send(JSON.stringify({ type: 'message', text: '/nick Eve\r\nAdmin' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'notice' && m.text.includes('known as')),
      3000, 'rename notice',
    );
    assert.ok(b.received.some((m) => m.text === 'You are now known as EveAdmin'));
    a.ws.close();
    b.ws.close();
  });
});

test('control characters are stripped from room names', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    // A room name carrying a newline lands in the same room, not a twin.
    const b = await connectClient(port, 'gen\neral', 'Bob');
    await waitFor(
      () => a.received.some((m) => m.type === 'notice' && m.text.includes('Bob joined')),
      3000,
      'join notice in the same room',
    );
    b.ws.send(JSON.stringify({ type: 'message', text: 'same room' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'message' && m.text === 'same room' && m.room === 'general'),
      3000,
      'message delivered with the cleaned room name',
    );
    a.ws.close();
    b.ws.close();
  });
});

test('non-string room, nick and text are rejected, never "[object Object]"', async (t) => {
  await withServer(t, async (port) => {
    // An object room must not become a room literally named "[object Object]".
    const a = await connectClient(port, { name: 'general' }, 'Alice');
    await waitFor(
      () => a.received.some((m) => m.type === 'error' && m.text === 'Room name is required'),
      3000,
      'object room rejected',
    );
    assert.equal(a.received.some((m) => m.type === 'history'), false);

    // The same connection can still join properly; an object nick falls
    // back to the Guest name instead of "[object Object]".
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');
    a.ws.send(JSON.stringify({ type: 'join', room: 'general', nick: { name: 'Alice' } }));
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history after valid join');
    await waitFor(
      () => b.received.some((m) => m.type === 'notice' && /Guest-\d+ joined the room/.test(m.text)),
      3000,
      'guest fallback notice',
    );

    // Non-string message text gets an error and is not broadcast/stored.
    a.ws.send(JSON.stringify({ type: 'message', text: { hello: 'world' } }));
    await waitFor(
      () => a.received.some((m) => m.type === 'error' && m.text === 'Message text must be a string'),
      3000,
      'object text rejected',
    );
    a.ws.send(JSON.stringify({ type: 'message', text: 'real text' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'message' && m.text === 'real text'),
      3000,
      'normal message still delivered',
    );
    assert.equal(b.received.some((m) => m.text === '[object Object]'), false);
    a.ws.close();
    b.ws.close();
  });
});

test('bare /nick gets a usage error instead of being broadcast', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');

    // The command with no name is a usage error for the sender only.
    a.ws.send(JSON.stringify({ type: 'message', text: '/nick' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'error' && m.text === 'Usage: /nick <name>'),
      3000,
      'usage error for bare /nick',
    );

    // A normal message still goes through, and "/nick" was never chat text.
    a.ws.send(JSON.stringify({ type: 'message', text: 'still Alice' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'message' && m.text === 'still Alice' && m.sender === 'Alice'),
      3000,
      'normal message after bare /nick',
    );
    assert.equal(b.received.some((m) => m.type === 'message' && m.text === '/nick'), false);
    a.ws.close();
    b.ws.close();
  });
});

test('/nick separated by a tab still renames instead of broadcasting', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');

    // A pasted command can carry a tab after /nick; it is the same command.
    a.ws.send(JSON.stringify({ type: 'message', text: '/nick\tAlicia' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'notice' && m.text === 'You are now known as Alicia'),
      3000,
      'rename notice for tab-separated /nick',
    );
    a.ws.send(JSON.stringify({ type: 'message', text: 'hello' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'message' && m.text === 'hello' && m.sender === 'Alicia'),
      3000,
      'message sent under the new nick',
    );
    assert.equal(b.received.some((m) => m.type === 'message' && m.text.includes('/nick')), false);
    a.ws.close();
    b.ws.close();
  });
});

test('/NICK in upper case still renames instead of broadcasting', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');

    a.ws.send(JSON.stringify({ type: 'message', text: '/NICK Alicia' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'notice' && m.text === 'You are now known as Alicia'),
      3000,
      'rename notice for upper-case /NICK',
    );
    a.ws.send(JSON.stringify({ type: 'message', text: 'hello' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'message' && m.text === 'hello' && m.sender === 'Alicia'),
      3000,
      'message sent under the new nick',
    );
    assert.equal(b.received.some((m) => m.type === 'message' && m.text.includes('/NICK')), false);
    a.ws.close();
    b.ws.close();
  });
});

test('/nick to the current name does not broadcast a rename', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');

    a.ws.send(JSON.stringify({ type: 'message', text: '/nick Alice' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'notice' && m.text === 'You are already known as Alice'),
      3000,
      'already-known notice for same-name /nick',
    );
    // A normal message still goes through under the same nick, and Bob
    // never saw a spurious "Alice is now known as Alice" notice.
    a.ws.send(JSON.stringify({ type: 'message', text: 'still here' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'message' && m.text === 'still here' && m.sender === 'Alice'),
      3000,
      'normal message after same-name /nick',
    );
    assert.equal(b.received.some((m) => m.type === 'notice' && m.text.includes('now known as')), false);
    a.ws.close();
    b.ws.close();
  });
});

test('re-joining the same room does not broadcast a second joined notice', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');
    // Bob joined after Alice, so only Alice saw a joined notice so far;
    // have Alice re-join and check Bob never sees her "arrive".
    a.ws.send(JSON.stringify({ type: 'join', room: 'general', nick: 'Alice' }));
    await waitFor(
      () => a.received.filter((m) => m.type === 'history').length >= 2,
      3000,
      'A gets fresh history on re-join',
    );
    await new Promise((r) => setTimeout(r, 300));
    assert.equal(
      b.received.some((m) => m.type === 'notice' && m.text === 'Alice joined the room'),
      false,
    );
    // Alice is still in the room and can chat after the re-join.
    a.ws.send(JSON.stringify({ type: 'message', text: 'still here' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'message' && m.text === 'still here'),
      3000,
      'B receives message after A re-joins',
    );
    a.ws.close();
    b.ws.close();
  });
});

test('switching rooms tells the old room the client left', async (t) => {
  await withServer(t, async (port) => {
    const a = await connectClient(port, 'general', 'Alice');
    const b = await connectClient(port, 'general', 'Bob');
    await waitFor(() => a.received.some((m) => m.type === 'history'), 3000, 'A history');
    await waitFor(() => b.received.some((m) => m.type === 'history'), 3000, 'B history');

    a.ws.send(JSON.stringify({ type: 'join', room: 'random', nick: 'Alice' }));
    await waitFor(
      () => b.received.some((m) => m.type === 'notice' && m.text === 'Alice left the room'),
      3000,
      'B sees Alice leave when she switches rooms',
    );
    // Alice is in the new room now: her message there does not reach Bob.
    a.ws.send(JSON.stringify({ type: 'message', text: 'in random now' }));
    await waitFor(
      () => a.received.some((m) => m.type === 'message' && m.text === 'in random now'),
      3000,
      'A message echoed in the new room',
    );
    assert.equal(b.received.some((m) => m.type === 'message' && m.text === 'in random now'), false);
    a.ws.close();
    b.ws.close();
  });
});
