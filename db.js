/**
 * PostgreSQL Database Module for Bridge Relay Server
 * (Production-ready version for Render / Railway)
 */

const { Pool } = require('pg');

// =============================================================================
// Configuration
// =============================================================================

const isProduction = process.env.NODE_ENV === 'production';

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,

  // Required for Render / cloud Postgres
  ssl: isProduction
    ? { rejectUnauthorized: false }
    : false,

  max: 20, // max connections
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 10000, // increased for cloud latency
});

// Optional: log connection errors (helps debugging)
pool.on('error', (err) => {
  console.error('Unexpected PostgreSQL error:', err);
});

// =============================================================================
// Schema Initialization
// =============================================================================

async function initializeSchema() {
  const client = await pool.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS rooms (
        room_id VARCHAR(36) PRIMARY KEY,
        auth_token VARCHAR(64) NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
      )
    `);

    await client.query(`
      CREATE TABLE IF NOT EXISTS room_members (
        room_id VARCHAR(36) REFERENCES rooms(room_id) ON DELETE CASCADE,
        device_id VARCHAR(36) NOT NULL,
        added_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        PRIMARY KEY (room_id, device_id)
      )
    `);

    await client.query(`
      CREATE INDEX IF NOT EXISTS idx_room_members_device_id 
      ON room_members(device_id)
    `);

    console.log('✅ Database schema initialized');
  } catch (err) {
    console.error('❌ Schema initialization failed:', err);
    throw err;
  } finally {
    client.release();
  }
}

// =============================================================================
// Room Operations
// =============================================================================

async function createRoom(roomId, authToken) {
  const client = await pool.connect();
  try {
    await client.query(
      'INSERT INTO rooms (room_id, auth_token) VALUES ($1, $2)',
      [roomId, authToken]
    );
    return { roomId, authToken, createdAt: new Date() };
  } finally {
    client.release();
  }
}

async function getRoom(roomId) {
  const client = await pool.connect();
  try {
    const result = await client.query(
      'SELECT room_id, auth_token, created_at FROM rooms WHERE room_id = $1',
      [roomId]
    );

    if (result.rows.length === 0) return null;

    return {
      roomId: result.rows[0].room_id,
      authToken: result.rows[0].auth_token,
      createdAt: result.rows[0].created_at,
    };
  } finally {
    client.release();
  }
}

async function getRoomWithMembers(roomId) {
  const client = await pool.connect();
  try {
    const roomResult = await client.query(
      'SELECT room_id, auth_token, created_at FROM rooms WHERE room_id = $1',
      [roomId]
    );

    if (roomResult.rows.length === 0) return null;

    const membersResult = await client.query(
      'SELECT device_id FROM room_members WHERE room_id = $1',
      [roomId]
    );

    return {
      roomId: roomResult.rows[0].room_id,
      authToken: roomResult.rows[0].auth_token,
      createdAt: roomResult.rows[0].created_at,
      members: new Set(membersResult.rows.map(r => r.device_id)),
    };
  } finally {
    client.release();
  }
}

async function deleteRoom(roomId) {
  const client = await pool.connect();
  try {
    const result = await client.query(
      'DELETE FROM rooms WHERE room_id = $1',
      [roomId]
    );
    return result.rowCount > 0;
  } finally {
    client.release();
  }
}

async function isRoomMember(roomId, deviceId) {
  const client = await pool.connect();
  try {
    const result = await client.query(
      'SELECT 1 FROM room_members WHERE room_id = $1 AND device_id = $2',
      [roomId, deviceId]
    );
    return result.rows.length > 0;
  } finally {
    client.release();
  }
}

async function addRoomMember(roomId, deviceId) {
  const client = await pool.connect();
  try {
    await client.query(
      `INSERT INTO room_members (room_id, device_id)
       VALUES ($1, $2)
       ON CONFLICT DO NOTHING`,
      [roomId, deviceId]
    );
  } finally {
    client.release();
  }
}

async function removeRoomMember(roomId, deviceId) {
  const client = await pool.connect();
  try {
    await client.query(
      'DELETE FROM room_members WHERE room_id = $1 AND device_id = $2',
      [roomId, deviceId]
    );
  } finally {
    client.release();
  }
}

async function getRoomsForDevice(deviceId) {
  const client = await pool.connect();
  try {
    const result = await client.query(
      'SELECT room_id FROM room_members WHERE device_id = $1',
      [deviceId]
    );
    return result.rows.map(r => r.room_id);
  } finally {
    client.release();
  }
}

// =============================================================================
// Shutdown
// =============================================================================

async function closePool() {
  console.log('Closing PostgreSQL pool...');
  await pool.end();
}

// =============================================================================
// Export
// =============================================================================

module.exports = {
  initializeSchema,
  createRoom,
  getRoom,
  getRoomWithMembers,
  deleteRoom,
  isRoomMember,
  addRoomMember,
  removeRoomMember,
  getRoomsForDevice,
  closePool,
};