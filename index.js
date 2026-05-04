/**
 * Bridge Relay Server
 *
 * A lightweight WebSocket relay server for cross-device pairing and messaging.
 * Uses PostgreSQL for persistent room storage.
 *
 * This server handles:
 * - Device pairing via 6-digit codes (single-use, 5-minute expiry)
 * - Permanent room creation with roomId and authToken after pairing
 * - Message relay between paired devices
 * - Reconnection via query params (roomId, deviceId, token)
 * - Graceful disconnect/reconnection handling
 *
 * Security: This server NEVER logs or stores message payloads.
 */

const { WebSocketServer, WebSocket } = require('ws');
const http = require('http');
const crypto = require('crypto');
require('dotenv').config();
const db = require('./db');

// =============================================================================
// Configuration from environment variables
// =============================================================================

const PORT = process.env.PORT || 8080;
const USE_TLS = process.env.USE_TLS === 'true';
const TLS_KEY_PATH = process.env.TLS_KEY_PATH;
const TLS_CERT_PATH = process.env.TLS_CERT_PATH;
const CODE_EXPIRY_MS = parseInt(process.env.CODE_EXPIRY_MS || '300000', 10); // 5 minutes default
const MAX_CODE_VALUE = 999999;
const MIN_CODE_VALUE = 100000;

// =============================================================================
// In-memory state (for active connections only)
// =============================================================================

/**
 * pendingPairing: Map<code, { deviceId: string, ws: WebSocket, createdAt: number }>
 * Temporary single-device waiting for second device to join via 6-digit code.
 * Each code has exactly ONE device waiting (the one who generated the code).
 */
const pendingPairing = new Map();

/**
 * activeConnections: Map<deviceId, { ws: WebSocket, roomId: string }>
 * Tracks active WebSocket connections and their rooms.
 * This is in-memory only - devices are removed when they disconnect.
 */
const activeConnections = new Map();

// =============================================================================
// Utility functions
// =============================================================================

/**
 * Generate a random 6-digit pairing code
 * @returns {string} 6-digit code as string (e.g., "123456")
 */
function generatePairingCode() {
  const code = Math.floor(
    Math.random() * (MAX_CODE_VALUE - MIN_CODE_VALUE + 1)
  ) + MIN_CODE_VALUE;
  return code.toString();
}

/**
 * Generate a secure room ID (UUID v4)
 * @returns {string}
 */
function generateRoomId() {
  return crypto.randomUUID();
}

/**
 * Generate a secure auth token
 * @returns {string} 32-character hex string
 */
function generateAuthToken() {
  return crypto.randomBytes(16).toString('hex');
}

/**
 * Clean up expired pending pairing codes
 */
function cleanupExpiredCodes() {
  const now = Date.now();
  for (const [code, pending] of pendingPairing.entries()) {
    if (now - pending.createdAt > CODE_EXPIRY_MS) {
      pendingPairing.delete(code);
      // Notify device that the code expired
      if (pending.ws.readyState === WebSocket.OPEN) {
        sendJson(pending.ws, {
          type: 'error',
          code: 'CODE_EXPIRED',
          message: 'Pairing code has expired'
        });
      }
    }
  }
}

// Run cleanup every minute
setInterval(cleanupExpiredCodes, 60000);

/**
 * Send a JSON message to a WebSocket client
 * @param {WebSocket} ws
 * @param {object} message
 */
function sendJson(ws, message) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(message));
  }
}

/**
 * Notify the other device in a room about an event
 * @param {string} roomId - Room ID
 * @param {string} excludeDeviceId - Device to exclude (usually the one who triggered the event)
 * @param {object} message - Message to send
 */
async function notifyRoomPeers(roomId, excludeDeviceId, message) {
  for (const [deviceId, conn] of activeConnections.entries()) {
    if (conn.roomId === roomId && deviceId !== excludeDeviceId) {
      sendJson(conn.ws, message);
    }
  }
}

// =============================================================================
// WebSocket server setup
// =============================================================================

let server;

async function startServer() {
  // Initialize database schema
  await db.initializeSchema();

  if (USE_TLS) {
    // HTTPS + WSS for production
    const fs = require('fs');

    if (!TLS_KEY_PATH || !TLS_CERT_PATH) {
      console.error('ERROR: TLS enabled but TLS_KEY_PATH or TLS_CERT_PATH not set');
      process.exit(1);
    }

    const httpsOptions = {
      key: fs.readFileSync(TLS_KEY_PATH),
      cert: fs.readFileSync(TLS_CERT_PATH)
    };

    server = https.createServer(httpsOptions);
    const wss = new WebSocketServer({ server });
    console.log(`Starting Bridge Relay Server (HTTPS/WSS) on port ${PORT}`);
    startWebSocketServer(wss);

    server.listen(PORT, () => {
      console.log(`Server listening on wss://0.0.0.0:${PORT}`);
    });
  } else {
    // Plain HTTP + WS for development
    server = http.createServer();
    const wss = new WebSocketServer({ server });
    console.log(`Starting Bridge Relay Server (HTTP/WS) on port ${PORT}`);
    startWebSocketServer(wss);

    server.listen(PORT, () => {
      console.log(`Server listening on ws://0.0.0.0:${PORT}`);
    });
  }
}

/**
 * Main WebSocket server handler
 * @param {WebSocketServer} wss
 */
function startWebSocketServer(wss) {
  wss.on('connection', async (ws, req) => {
    // Extract client IP for logging (without storing connection details)
    const clientIp = req.headers['x-forwarded-for'] || req.socket.remoteAddress;
    console.log(`[${new Date().toISOString()}] New connection from ${clientIp}`);

    // Parse query params for reconnection
    const url = new URL(req.url, `http://${req.headers.host}`);
    const queryRoomId = url.searchParams.get('room');
    const queryDeviceId = url.searchParams.get('deviceId');
    const queryToken = url.searchParams.get('token');

    // Store deviceId when we receive it
    let deviceId = null;

    // If query params present, this is a reconnection attempt
    if (queryRoomId && queryDeviceId && queryToken) {
      const validation = await validateReconnection(queryRoomId, queryDeviceId, queryToken);
      if (!validation.valid) {
        sendJson(ws, {
          type: 'error',
          code: 'RECONNECTION_FAILED',
          message: validation.error
        });
        ws.close(1008, validation.error);
        return;
      }

      // Reconnection successful
      deviceId = queryDeviceId;

      // Close old socket if exists
      const oldConn = activeConnections.get(deviceId);
      if (oldConn && oldConn.ws !== ws) {
        // Mark the old connection as replaced so its close handler doesn't send device_offline
        oldConn.ws._replaced = true;
        oldConn.ws.close(1001, 'Replaced by new connection');
      }
  
      // Add new connection FIRST (before notifying peers)
      activeConnections.set(deviceId, { ws, roomId: queryRoomId });
  
      console.log(`[${new Date().toISOString()}] Device ${deviceId.substring(0, 8)}... reconnected to room ${queryRoomId}`);
  
      // Collect other users in the room (excluding ourselves)
      const otherUsers = [];
      for (const [otherId, conn] of activeConnections.entries()) {
        if (conn.roomId === queryRoomId && otherId !== deviceId) {
          otherUsers.push(otherId);
        }
      }
  
      // Now notify peer (after device is in activeConnections so they can respond)
      console.log(`[${new Date().toISOString()}] Sending device_online to peers of room ${queryRoomId}`);
      await notifyRoomPeers(queryRoomId, deviceId, {
        type: 'device_online',
        deviceId: deviceId
      });
  
      sendJson(ws, {
        type: 'reconnected',
        roomId: queryRoomId,
        otherUsers: otherUsers
      });
    }

    ws.on('message', async (data) => {
      let message;
      try {
        message = JSON.parse(data.toString());
      } catch (e) {
        sendJson(ws, {
          type: 'error',
          code: 'INVALID_JSON',
          message: 'Failed to parse message as JSON'
        });
        return;
      }

      // =====================================================================
      // Handle "generate_code" - First device requests a pairing code
      // =====================================================================
      if (message.type === 'generate_code') {
        deviceId = message.deviceId;

        if (!deviceId || typeof deviceId !== 'string') {
          sendJson(ws, {
            type: 'error',
            code: 'INVALID_DEVICE_ID',
            message: 'deviceId is required'
          });
          return;
        }

        // Generate a unique code (ensure it doesn't already exist)
        let code;
        do {
          code = generatePairingCode();
        } while (pendingPairing.has(code));

        // Store pending pairing
        pendingPairing.set(code, {
          deviceId,
          ws,
          createdAt: Date.now()
        });

        console.log(`[${new Date().toISOString()}] Code generated: ${code} for device: ${deviceId.substring(0, 8)}...`);

        sendJson(ws, {
          type: 'code_generated',
          code: code,
          expiresIn: CODE_EXPIRY_MS / 1000 // seconds
        });
        return;
      }

      // =====================================================================
      // Handle "join_room" - Second device joins with a pairing code
      // =====================================================================
      if (message.type === 'join_room') {
        const code = message.code;
        const joiningDeviceId = message.deviceId;

        if (!code || !joiningDeviceId) {
          sendJson(ws, {
            type: 'error',
            code: 'MISSING_PARAMS',
            message: 'code and deviceId are required'
          });
          return;
        }

        const pending = pendingPairing.get(code);

        // Check if pending room exists
        if (!pending) {
          sendJson(ws, {
            type: 'error',
            code: 'ROOM_NOT_FOUND',
            message: 'No pending pairing session found with this code'
          });
          return;
        }

        // Check if code has expired
        if (Date.now() - pending.createdAt > CODE_EXPIRY_MS) {
          pendingPairing.delete(code);
          sendJson(ws, {
            type: 'error',
            code: 'CODE_EXPIRED',
            message: 'Pairing code has expired'
          });
          return;
        }

        // Check if device is trying to pair with itself
        if (pending.deviceId === joiningDeviceId) {
          sendJson(ws, {
            type: 'error',
            code: 'SAME_DEVICE',
            message: 'Cannot pair a device with itself'
          });
          return;
        }

        // Assign deviceId for this connection
        deviceId = joiningDeviceId;

        console.log(`[${new Date().toISOString()}] Device ${joiningDeviceId.substring(0, 8)}... joined room with code ${code}`);
    
        // Create permanent room with roomId and authToken
        const roomId = generateRoomId();
        const authToken = generateAuthToken();
    
        // Save room to database
        await db.createRoom(roomId, authToken);
        await db.addRoomMember(roomId, pending.deviceId);
        await db.addRoomMember(roomId, joiningDeviceId);
    
        // Determine Device A's current WebSocket
        // If Device A has reconnected (is in activeConnections), use their new WebSocket
        // Otherwise, use the stored pending.ws (which might be dead)
        let deviceAws = pending.ws;
        const existingConn = activeConnections.get(pending.deviceId);
        if (existingConn) {
          // Device A has reconnected with a new WebSocket - use that instead
          console.log(`[${new Date().toISOString()}] Device A has reconnected, using new WebSocket instead of pending.ws`);
          deviceAws = existingConn.ws;
          // Close the old pending.ws if it's different from the new one
          if (pending.ws !== existingConn.ws && pending.ws.readyState === WebSocket.OPEN) {
            pending.ws.close(1001, 'Replaced by new connection');
          }
        } else {
          console.log(`[${new Date().toISOString()}] Device A has NOT reconnected, pending.ws readyState=${pending.ws.readyState}`);
        }
    
        // Add both devices to active connections (update Device A's entry if it exists)
        activeConnections.set(pending.deviceId, { ws: deviceAws, roomId });
        activeConnections.set(joiningDeviceId, { ws, roomId });
    
        // Notify BOTH devices that pairing is complete with roomId and token
        const pairedMessage = {
          type: 'paired',
          roomId: roomId,
          token: authToken
        };
    
        console.log(`[${new Date().toISOString()}] Sending 'paired' to Device A (${pending.deviceId.substring(0, 8)}...) via ws: readyState=${deviceAws.readyState}`);
        sendJson(deviceAws, pairedMessage);
        console.log(`[${new Date().toISOString()}] Sending 'paired' to Device B (${joiningDeviceId.substring(0, 8)}...) via ws: readyState=${ws.readyState}`);
        sendJson(ws, pairedMessage);
    
        // Remove from pending
        pendingPairing.delete(code);
    
        console.log(`[${new Date().toISOString()}] Pairing complete. Room ${roomId} created with token ${authToken.substring(0, 8)}...`);
        return;
      }

      // =====================================================================
      // Handle "relay" - Forward message to paired device
      // =====================================================================
      if (message.type === 'relay') {
        if (!deviceId) {
          deviceId = message.deviceId;
        }
  
        if (!deviceId) {
          sendJson(ws, {
            type: 'error',
            code: 'NOT_PAIRED',
            message: 'Device not paired. Please pair first.'
          });
          return;
        }
  
        const conn = activeConnections.get(deviceId);
        if (!conn) {
          sendJson(ws, {
            type: 'error',
            code: 'NOT_PAIRED',
            message: 'Device not paired. Please pair first.'
          });
          return;
        }
  
        // SECURITY: We do NOT log the payload, just relay it
        await notifyRoomPeers(conn.roomId, deviceId, {
          type: 'relay',
          from: deviceId,
          payload: message.payload
        });
        return;
      }
  
      // =====================================================================
      // Handle "device_status" - Forward device status to paired device
      // =====================================================================
      if (message.type === 'device_status') {
        if (!deviceId) {
          deviceId = message.deviceId;
        }
  
        if (!deviceId) {
          sendJson(ws, {
            type: 'error',
            code: 'NOT_PAIRED',
            message: 'Device not paired. Please pair first.'
          });
          return;
        }
  
        const conn = activeConnections.get(deviceId);
        if (!conn) {
          sendJson(ws, {
            type: 'error',
            code: 'NOT_PAIRED',
            message: 'Device not paired. Please pair first.'
          });
          return;
        }
  
        // Relay device status to peer (without logging the data)
        await notifyRoomPeers(conn.roomId, deviceId, {
          type: 'device_status',
          ...message
        });
        return;
      }
    
        // =====================================================================
        // Handle "request_peer_status" - Peer is requesting our device status
        // =====================================================================
        if (message.type === 'request_peer_status') {
          if (!deviceId) {
            deviceId = message.deviceId;
          }
    
          if (!deviceId) {
            sendJson(ws, {
              type: 'error',
              code: 'NOT_PAIRED',
              message: 'Device not paired. Please pair first.'
            });
            return;
          }
    
          const conn = activeConnections.get(deviceId);
          if (!conn) {
            sendJson(ws, {
              type: 'error',
              code: 'NOT_PAIRED',
              message: 'Device not paired. Please pair first.'
            });
            return;
          }
    
          // Forward the request to peers, asking them to send their status
          const peerDeviceId = message.peerDeviceId;
          console.log(`[${new Date().toISOString()}] request_peer_status from ${deviceId.substring(0, 8)}..., peerDeviceId: ${peerDeviceId || 'broadcast'}`);
          if (peerDeviceId) {
            // Specific peer requested
            await notifyRoomPeers(conn.roomId, deviceId, {
              type: 'request_peer_status',
              requestingDeviceId: deviceId,
              peerDeviceId: peerDeviceId
            });
          } else {
            // Broadcast to all peers in the room
            await notifyRoomPeers(conn.roomId, deviceId, {
              type: 'request_peer_status',
              requestingDeviceId: deviceId
            });
          }
          return;
        }

      // =====================================================================
      // Handle "ping" - Keep-alive check
      // =====================================================================
      if (message.type === 'ping') {
        sendJson(ws, { type: 'pong' });
        return;
      }

      // Unknown message type
      sendJson(ws, {
        type: 'error',
        code: 'UNKNOWN_MESSAGE_TYPE',
        message: `Unknown message type: ${message.type}`
      });
    });

    ws.on('close', async () => {
      console.log(`[${new Date().toISOString()}] Connection closed for device: ${deviceId ? deviceId.substring(0, 8) + '...' : 'unknown'}`);
      // Skip if this connection was replaced (not a real disconnect)
      if (ws._replaced) {
        console.log(`[${new Date().toISOString()}] Connection was replaced, skipping device_offline`);
        return;
      }
      if (deviceId) {
        const conn = activeConnections.get(deviceId);
        // Only notify if this specific WebSocket is the one in activeConnections
        // (not a newer connection that replaced it)
        if (conn && conn.ws === ws) {
          // Notify peer about disconnect
          await notifyRoomPeers(conn.roomId, deviceId, {
            type: 'device_offline',
            deviceId: deviceId
          });
          // Remove from active connections (but room data persists in DB)
          activeConnections.delete(deviceId);
        }
      }
    });

    ws.on('error', (error) => {
      console.error(`[${new Date().toISOString()}] WebSocket error: ${error.message}`);
    });

    // Handle pong responses for keep-alive
    ws.isAlive = true;
    ws.on('pong', () => {
      ws.isAlive = true;
    });
  });

  // =============================================================================
  // Keep-alive ping interval (detect stale connections)
  // =============================================================================
  const pingInterval = setInterval(() => {
    wss.clients.forEach((ws) => {
      if (ws.isAlive === false) {
        return ws.terminate();
      }
      ws.isAlive = false;
      ws.ping();
    });
  }, 30000);

  wss.on('close', () => {
    clearInterval(pingInterval);
  });

  // =============================================================================
  // Graceful shutdown
  // =============================================================================
  process.on('SIGTERM', async () => {
    console.log('SIGTERM received, shutting down gracefully...');
    wss.clients.forEach((client) => {
      client.close(1001, 'Server shutting down');
    });
    server.close(async () => {
      await db.closePool();
      console.log('Server closed');
      process.exit(0);
    });
  });

  process.on('SIGINT', async () => {
    console.log('SIGINT received, shutting down gracefully...');
    wss.clients.forEach((client) => {
      client.close(1001, 'Server shutting down');
    });
    server.close(async () => {
      await db.closePool();
      console.log('Server closed');
      process.exit(0);
    });
  });
}

/**
 * Validate reconnection params from query string
 * @param {string} roomId
 * @param {string} deviceId
 * @param {string} token
 * @returns {Promise<{ valid: boolean, error?: string, room?: object }>}
 */
async function validateReconnection(roomId, deviceId, token) {
  if (!roomId || !deviceId || !token) {
    return { valid: false, error: 'Missing reconnection parameters' };
  }

  const room = await db.getRoom(roomId);
  if (!room) {
    return { valid: false, error: 'Room not found' };
  }

  if (room.authToken !== token) {
    return { valid: false, error: 'Invalid token' };
  }

  const isMember = await db.isRoomMember(roomId, deviceId);
  if (!isMember) {
    return { valid: false, error: 'Device not in room' };
  }

  return { valid: true, room };
}

// Start the server
startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});