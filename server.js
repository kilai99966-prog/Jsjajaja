const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const Database = require('better-sqlite3');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || __dirname;
fs.mkdirSync(DATA_DIR, { recursive: true });

const db = new Database(path.join(DATA_DIR, 'nimbus.db'));
db.pragma('journal_mode = WAL');

db.exec(`
  CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    username TEXT UNIQUE NOT NULL,
    about TEXT DEFAULT '',
    avatar TEXT,
    online INTEGER DEFAULT 0,
    last_seen INTEGER DEFAULT 0
  );

  CREATE TABLE IF NOT EXISTS chats (
    id TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    title TEXT NOT NULL,
    username TEXT DEFAULT '',
    about TEXT DEFAULT '',
    avatar TEXT,
    owner_id TEXT,
    members_json TEXT NOT NULL,
    pinned_msg_json TEXT,
    created_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    chat_id TEXT NOT NULL,
    sender_id TEXT NOT NULL,
    sender_name TEXT NOT NULL,
    sender_username TEXT DEFAULT '',
    sender_avatar TEXT,
    text TEXT DEFAULT '',
    image TEXT,
    audio TEXT,
    audio_dur INTEGER DEFAULT 0,
    forwarded_from TEXT,
    ts INTEGER NOT NULL,
    edited INTEGER DEFAULT 0,
    reply_json TEXT,
    reactions_json TEXT DEFAULT '{}'
  );

  CREATE TABLE IF NOT EXISTS read_state (
    user_id TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    last_read_ts INTEGER DEFAULT 0,
    PRIMARY KEY (user_id, chat_id)
  );
`);

const cols = db.prepare('PRAGMA table_info(messages)').all().map(c => c.name);
if (!cols.includes('audio')) db.exec('ALTER TABLE messages ADD COLUMN audio TEXT');
if (!cols.includes('audio_dur')) db.exec('ALTER TABLE messages ADD COLUMN audio_dur INTEGER DEFAULT 0');
if (!cols.includes('forwarded_from')) db.exec('ALTER TABLE messages ADD COLUMN forwarded_from TEXT');

app.use(express.json({ limit: '15mb' }));
app.use(express.static(path.join(__dirname, 'public')));

function cleanUsername(u) {
  return String(u || '').trim().replace(/^@+/, '').toLowerCase();
}

function mapUser(row) {
  if (!row) return null;
  return {
    id: row.id,
    name: row.name,
    username: row.username,
    about: row.about || '',
    avatar: row.avatar || null,
    online: !!row.online,
    lastSeen: row.last_seen || 0
  };
}

function mapMessage(row) {
  return {
    id: row.id,
    chatId: row.chat_id,
    senderId: row.sender_id,
    senderName: row.sender_name,
    senderUsername: row.sender_username || '',
    senderAvatar: row.sender_avatar || null,
    text: row.text || '',
    image: row.image || null,
    audio: row.audio || null,
    audioDur: row.audio_dur || 0,
    forwardedFrom: row.forwarded_from || null,
    ts: row.ts,
    edited: !!row.edited,
    replyTo: row.reply_json ? JSON.parse(row.reply_json) : null,
    reactions: row.reactions_json ? JSON.parse(row.reactions_json) : {}
  };
}

function calcUnread(chatId, userId) {
  if (!userId) return 0;
  const st = db.prepare('SELECT last_read_ts FROM read_state WHERE user_id = ? AND chat_id = ?').get(userId, chatId);
  const after = st ? st.last_read_ts : 0;
  const row = db.prepare('SELECT COUNT(*) AS cnt FROM messages WHERE chat_id = ? AND sender_id != ? AND ts > ?').get(chatId, userId, after);
  return row ? row.cnt : 0;
}

function mapChat(row, userId) {
  const members = JSON.parse(row.members_json || '[]');
  const lastRow = db.prepare('SELECT * FROM messages WHERE chat_id = ? ORDER BY ts DESC LIMIT 1').get(row.id);
  return {
    id: row.id,
    type: row.type,
    title: row.title,
    username: row.username || '',
    about: row.about || '',
    avatar: row.avatar || null,
    ownerId: row.owner_id || null,
    members,
    pinnedMessage: row.pinned_msg_json ? JSON.parse(row.pinned_msg_json) : null,
    createdAt: row.created_at,
    lastMessage: lastRow ? mapMessage(lastRow) : null,
    unreadCount: calcUnread(row.id, userId)
  };
}

db.prepare('UPDATE users SET online = 0').run();

app.post('/api/auth', (req, res) => {
  const { id, name, username, about, avatar } = req.body || {};
  const cleanName = String(name || '').trim();
  const cleanUn = cleanUsername(username);

  if (!cleanName) return res.status(400).json({ error: 'Введите имя' });
  if (!cleanUn || !/^[a-z0-9_]{3,24}$/.test(cleanUn)) {
    return res.status(400).json({ error: 'Юзернейм: 3–24 символа (a-z, 0-9, _)' });
  }

  const taken = db.prepare('SELECT id FROM users WHERE username = ?').get(cleanUn);
  if (taken && taken.id !== id) {
    return res.status(409).json({ error: 'Этот @username уже занят' });
  }

  const existing = id ? db.prepare('SELECT * FROM users WHERE id = ?').get(id) : null;
  const userId = existing ? existing.id : ('u_' + Date.now().toString(36) + '_' + Math.random().toString(36).slice(2, 6));
  const now = Date.now();

  const nextUser = {
    id: userId,
    name: cleanName,
    username: cleanUn,
    about: about !== undefined ? String(about).trim() : (existing ? existing.about : ''),
    avatar: avatar !== undefined ? avatar : (existing ? existing.avatar : null),
    online: 1,
    last_seen: now
  };

  db.prepare(`
    INSERT INTO users (id, name, username, about, avatar, online, last_seen)
    VALUES (@id, @name, @username, @about, @avatar, @online, @last_seen)
    ON CONFLICT(id) DO UPDATE SET
      name = excluded.name,
      username = excluded.username,
      about = excluded.about,
      avatar = excluded.avatar,
      online = excluded.online,
      last_seen = excluded.last_seen
  `).run(nextUser);

  const mapped = mapUser(nextUser);
  io.emit('user:update', mapped);
  res.json({ user: mapped });
});

app.put('/api/profile/:userId', (req, res) => {
  const curRow = db.prepare('SELECT * FROM users WHERE id = ?').get(req.params.userId);
  if (!curRow) return res.status(404).json({ error: 'Пользователь не найден' });

  const { name, username, about, avatar } = req.body || {};
  let nextName = curRow.name;
  let nextUn = curRow.username;

  if (name !== undefined) {
    if (!String(name).trim()) return res.status(400).json({ error: 'Имя не может быть пустым' });
    nextName = String(name).trim();
  }
  if (username !== undefined) {
    nextUn = cleanUsername(username);
    if (!nextUn || !/^[a-z0-9_]{3,24}$/.test(nextUn)) {
      return res.status(400).json({ error: 'Юзернейм: 3–24 символа (a-z, 0-9, _)' });
    }
    const taken = db.prepare('SELECT id FROM users WHERE username = ?').get(nextUn);
    if (taken && taken.id !== curRow.id) {
      return res.status(409).json({ error: 'Этот @username уже занят' });
    }
  }

  const nextAbout = about !== undefined ? String(about).trim() : curRow.about;
  const nextAvatar = avatar !== undefined ? avatar : curRow.avatar;
  const now = Date.now();

  db.prepare(`
    UPDATE users SET name = ?, username = ?, about = ?, avatar = ?, last_seen = ? WHERE id = ?
  `).run(nextName, nextUn, nextAbout, nextAvatar, now, curRow.id);

  const mapped = mapUser({ ...curRow, name: nextName, username: nextUn, about: nextAbout, avatar: nextAvatar, last_seen: now });
  io.emit('user:update', mapped);
  res.json({ user: mapped });
});

app.get('/api/state', (req, res) => {
  const userId = req.query.userId;
  const allRows = db.prepare('SELECT * FROM chats ORDER BY created_at DESC').all();
  const visible = allRows
    .map(r => mapChat(r, userId))
    .filter(c => c.type === 'channel' || !userId || c.members.includes(userId));
  const users = db.prepare('SELECT * FROM users').all().map(mapUser);
  res.json({ chats: visible, users });
});

app.post('/api/chats', (req, res) => {
  const { type, title, username, about, avatar, ownerId, members } = req.body || {};
  if (!['direct', 'group', 'channel'].includes(type)) {
    return res.status(400).json({ error: 'Неверный тип чата' });
  }
  if (!title || !String(title).trim()) {
    return res.status(400).json({ error: 'Введите название' });
  }

  if (type === 'direct' && Array.isArray(members) && members.length >= 1) {
    const u1 = members[0];
    const u2 = members[1] || members[0];
    const existingRows = db.prepare("SELECT * FROM chats WHERE type = 'direct'").all();
    const found = existingRows.find(r => {
      const m = JSON.parse(r.members_json || '[]');
      if (u1 === u2) return m.length === 1 && m[0] === u1;
      return m.includes(u1) && m.includes(u2);
    });
    if (found) {
      return res.json({ chat: mapChat(found, ownerId), existed: true });
    }
  }

  const chatId = 'c_' + Date.now().toString(36) + '_' + Math.random().toString(36).slice(2, 5);
  const memberSet = new Set([ownerId, ...(Array.isArray(members) ? members : [])].filter(Boolean));
  const createdAt = Date.now();

  const row = {
    id: chatId,
    type,
    title: String(title).trim(),
    username: cleanUsername(username),
    about: String(about || '').trim(),
    avatar: avatar || null,
    owner_id: ownerId || null,
    members_json: JSON.stringify(Array.from(memberSet)),
    pinned_msg_json: null,
    created_at: createdAt
  };

  db.prepare(`
    INSERT INTO chats (id, type, title, username, about, avatar, owner_id, members_json, pinned_msg_json, created_at)
    VALUES (@id, @type, @title, @username, @about, @avatar, @owner_id, @members_json, @pinned_msg_json, @created_at)
  `).run(row);

  const mapped = mapChat(row, ownerId);
  io.emit('chat:created', mapped);
  res.json({ chat: mapped });
});

app.post('/api/chats/:chatId/join', (req, res) => {
  const { userId } = req.body || {};
  const row = db.prepare('SELECT * FROM chats WHERE id = ?').get(req.params.chatId);
  if (!row) return res.status(404).json({ error: 'Чат не найден' });
  const members = JSON.parse(row.members_json || '[]');
  if (userId && !members.includes(userId)) {
    members.push(userId);
    db.prepare('UPDATE chats SET members_json = ? WHERE id = ?').run(JSON.stringify(members), row.id);
  }
  const mapped = mapChat({ ...row, members_json: JSON.stringify(members) }, userId);
  io.emit('chat:updated', mapped);
  res.json({ chat: mapped });
});

app.post('/api/chats/:chatId/leave', (req, res) => {
  const { userId } = req.body || {};
  const row = db.prepare('SELECT * FROM chats WHERE id = ?').get(req.params.chatId);
  if (!row) return res.status(404).json({ error: 'Чат не найден' });
  const members = JSON.parse(row.members_json || '[]').filter(id => id !== userId);
  db.prepare('UPDATE chats SET members_json = ? WHERE id = ?').run(JSON.stringify(members), row.id);
  const mapped = mapChat({ ...row, members_json: JSON.stringify(members) }, userId);
  io.emit('chat:updated', mapped);
  res.json({ ok: true, chat: mapped });
});

app.post('/api/chats/:chatId/read', (req, res) => {
  const { userId } = req.body || {};
  if (!userId) return res.json({ ok: true });
  const now = Date.now();
  db.prepare(`
    INSERT INTO read_state (user_id, chat_id, last_read_ts)
    VALUES (?, ?, ?)
    ON CONFLICT(user_id, chat_id) DO UPDATE SET last_read_ts = excluded.last_read_ts
  `).run(userId, req.params.chatId, now);
  res.json({ ok: true });
});

app.delete('/api/chats/:chatId/messages', (req, res) => {
  db.prepare('DELETE FROM messages WHERE chat_id = ?').run(req.params.chatId);
  db.prepare('UPDATE chats SET pinned_msg_json = NULL WHERE id = ?').run(req.params.chatId);
  io.to('chat:' + req.params.chatId).emit('chat:cleared', { chatId: req.params.chatId });
  io.emit('chat:bump', { chatId: req.params.chatId, lastMessage: null });
  res.json({ ok: true });
});

app.get('/api/chats/:chatId/messages', (req, res) => {
  const rows = db.prepare('SELECT * FROM messages WHERE chat_id = ? ORDER BY ts ASC').all(req.params.chatId);
  res.json({ messages: rows.map(mapMessage) });
});

io.on('connection', (socket) => {
  let currentUserId = null;

  socket.on('user:online', (userId) => {
    currentUserId = userId;
    const row = db.prepare('SELECT * FROM users WHERE id = ?').get(userId);
    if (row) {
      const now = Date.now();
      db.prepare('UPDATE users SET online = 1, last_seen = ? WHERE id = ?').run(now, userId);
      io.emit('user:update', mapUser({ ...row, online: 1, last_seen: now }));
    }
  });

  socket.on('join:chat', (chatId) => {
    socket.join('chat:' + chatId);
  });

  socket.on('typing', ({ chatId, userId, isTyping }) => {
    const u = db.prepare('SELECT name FROM users WHERE id = ?').get(userId);
    socket.to('chat:' + chatId).emit('typing', {
      chatId,
      userId,
      name: u ? u.name : 'Пользователь',
      isTyping: !!isTyping
    });
  });

  socket.on('message:send', (payload, ack) => {
    const { chatId, senderId, text, image, audio, audioDur, forwardedFrom, replyTo } = payload || {};
    const cleanText = String(text || '').trim();
    if (!chatId || (!cleanText && !image && !audio)) return;

    const chat = db.prepare('SELECT * FROM chats WHERE id = ?').get(chatId);
    if (!chat) return;
    if (chat.type === 'channel' && chat.owner_id && senderId !== chat.owner_id) {
      if (typeof ack === 'function') ack({ ok: false, error: 'Писать в канал может только владелец' });
      return;
    }

    const sender = db.prepare('SELECT * FROM users WHERE id = ?').get(senderId) || {
      name: 'Пользователь', username: '', avatar: null
    };

    const msg = {
      id: 'm_' + Date.now().toString(36) + '_' + Math.random().toString(36).slice(2, 6),
      chat_id: chatId,
      sender_id: senderId,
      sender_name: sender.name,
      sender_username: sender.username || '',
      sender_avatar: sender.avatar || null,
      text: cleanText,
      image: image || null,
      audio: audio || null,
      audio_dur: Number(audioDur) || 0,
      forwarded_from: forwardedFrom || null,
      ts: Date.now(),
      edited: 0,
      reply_json: replyTo ? JSON.stringify(replyTo) : null,
      reactions_json: '{}'
    };

    db.prepare(`
      INSERT INTO messages (id, chat_id, sender_id, sender_name, sender_username, sender_avatar, text, image, audio, audio_dur, forwarded_from, ts, edited, reply_json, reactions_json)
      VALUES (@id, @chat_id, @sender_id, @sender_name, @sender_username, @sender_avatar, @text, @image, @audio, @audio_dur, @forwarded_from, @ts, @edited, @reply_json, @reactions_json)
    `).run(msg);

    const mapped = mapMessage(msg);
    io.to('chat:' + chatId).emit('message:new', mapped);
    io.emit('chat:bump', { chatId, lastMessage: mapped, senderId });
    if (typeof ack === 'function') ack({ ok: true, message: mapped });
  });

  socket.on('message:edit', ({ chatId, messageId, userId, text }) => {
    const cleanText = String(text || '').trim();
    if (!cleanText) return;
    const row = db.prepare('SELECT * FROM messages WHERE id = ? AND chat_id = ? AND sender_id = ?').get(messageId, chatId, userId);
    if (!row) return;
    db.prepare('UPDATE messages SET text = ?, edited = 1 WHERE id = ?').run(cleanText, messageId);
    io.to('chat:' + chatId).emit('message:updated', mapMessage({ ...row, text: cleanText, edited: 1 }));
  });

  socket.on('message:react', ({ chatId, messageId, userId, emoji }) => {
    const row = db.prepare('SELECT * FROM messages WHERE id = ? AND chat_id = ?').get(messageId, chatId);
    if (!row || !emoji) return;
    const reactions = JSON.parse(row.reactions_json || '{}');
    reactions[emoji] = reactions[emoji] || [];
    const idx = reactions[emoji].indexOf(userId);
    if (idx >= 0) {
      reactions[emoji].splice(idx, 1);
      if (!reactions[emoji].length) delete reactions[emoji];
    } else {
      reactions[emoji].push(userId);
    }
    const jsonStr = JSON.stringify(reactions);
    db.prepare('UPDATE messages SET reactions_json = ? WHERE id = ?').run(jsonStr, messageId);
    io.to('chat:' + chatId).emit('message:updated', mapMessage({ ...row, reactions_json: jsonStr }));
  });

  socket.on('message:delete', ({ chatId, messageId, userId }) => {
    const info = db.prepare('DELETE FROM messages WHERE id = ? AND chat_id = ? AND sender_id = ?').run(messageId, chatId, userId);
    if (info.changes > 0) {
      io.to('chat:' + chatId).emit('message:deleted', { chatId, messageId });
    }
  });

  socket.on('chat:pin', ({ chatId, messageId, userId }) => {
    const chat = db.prepare('SELECT * FROM chats WHERE id = ?').get(chatId);
    if (!chat || chat.owner_id !== userId) return;
    const msgRow = db.prepare('SELECT * FROM messages WHERE id = ? AND chat_id = ?').get(messageId, chatId);
    if (!msgRow) return;
    const pinned = { id: msgRow.id, text: msgRow.text || (msgRow.audio ? 'Голосовое' : 'Фото'), senderName: msgRow.sender_name };
    const jsonStr = JSON.stringify(pinned);
    db.prepare('UPDATE chats SET pinned_msg_json = ? WHERE id = ?').run(jsonStr, chatId);
    io.emit('chat:updated', mapChat({ ...chat, pinned_msg_json: jsonStr }, userId));
  });

  socket.on('disconnect', () => {
    if (currentUserId) {
      const row = db.prepare('SELECT * FROM users WHERE id = ?').get(currentUserId);
      if (row) {
        const now = Date.now();
        db.prepare('UPDATE users SET online = 0, last_seen = ? WHERE id = ?').run(now, currentUserId);
        io.emit('user:update', mapUser({ ...row, online: 0, last_seen: now }));
      }
    }
  });
});

server.listen(PORT, () => {
  console.log('Nimbus server running on port', PORT);
});
