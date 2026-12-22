import { Redis } from '@upstash/redis';
import { proto, initAuthCreds, BufferJSON } from '@whiskeysockets/baileys';
import fs from 'fs';

/**
 * Cloud-persistent Baileys authentication state backed by Upstash Redis.
 * Solves Render's ephemeral disk wipes by storing credentials in the cloud.
 */
export async function useRedisAuthState(sessionPrefix = 'simkis:auth') {
  const redisUrl = process.env.UPSTASH_REDIS_REST_URL;
  const redisToken = process.env.UPSTASH_REDIS_REST_TOKEN;

  if (!redisUrl || !redisToken) {
    throw new Error('UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN must be set');
  }

  const redis = new Redis({
    url: redisUrl,
    token: redisToken,
    // Keep raw JSON strings so BufferJSON.reviver parses once and numeric LID/PN strings stay strings.
    automaticDeserialization: false,
  });

  const readData = async (key) => {
    try {
      const data = await redis.get(`${sessionPrefix}:${key}`);
      if (!data) return null;
      const raw = typeof data === 'string' ? data : JSON.stringify(data);
      return JSON.parse(raw, BufferJSON.reviver);
    } catch (e) {
      return null;
    }
  };

  const writeData = async (key, value) => {
    try {
      const serialized = JSON.stringify(value, BufferJSON.replacer);
      await redis.set(`${sessionPrefix}:${key}`, serialized);
    } catch (e) {
      console.error(`⚠️ Redis write error (${key}):`, e.message || e);
    }
  };

  const removeData = async (key) => {
    try {
      await redis.del(`${sessionPrefix}:${key}`);
    } catch (e) {
      console.error(`⚠️ Redis delete error (${key}):`, e.message || e);
    }
  };

  // Seed Redis from existing local session files if Redis is currently empty
  let creds = await readData('creds');
  if (!creds && fs.existsSync('baileys_auth/creds.json')) {
    console.log('🔄 Seeding existing WhatsApp session into Upstash Redis...');
    try {
      const files = fs.readdirSync('baileys_auth');
      for (const file of files) {
        if (file.endsWith('.json')) {
          const raw = fs.readFileSync(`baileys_auth/${file}`, 'utf-8');
          const parsed = JSON.parse(raw, BufferJSON.reviver);
          const keyName = file.replace(/\.json$/, '');
          await writeData(keyName, parsed);
        }
      }
      creds = await readData('creds');
      console.log('✅ Successfully seeded session to Redis! Identity:', creds?.me?.name || creds?.me?.id);
    } catch (err) {
      console.error('⚠️ Session migration warning:', err.message || err);
    }
  }

  if (!creds) {
    creds = initAuthCreds();
    await writeData('v7_migrated', true);
  } else if (creds.registered && !(await readData('v7_migrated'))) {
    // One-time Baileys v7 migration: drop stale v6 PN/LID sessions (e.g. frozen PN ratchets)
    // while keeping creds, pre-keys, and app-state keys intact so no QR re-scan is needed.
    try {
      const oldSessionKeys = await redis.keys(`${sessionPrefix}:session-*`);
      if (oldSessionKeys && oldSessionKeys.length > 0) {
        console.log(`🧹 Migrating auth state to Baileys v7: clearing ${oldSessionKeys.length} stale v6 Signal sessions...`);
        for (let i = 0; i < oldSessionKeys.length; i += 50) {
          const pipe = redis.pipeline();
          for (const k of oldSessionKeys.slice(i, i + 50)) {
            pipe.del(k);
          }
          await pipe.exec();
        }
      }
      await writeData('v7_migrated', true);
      console.log('✅ Baileys v7 session migration marker saved.');
    } catch (err) {
      console.error('⚠️ Baileys v7 session migration warning:', err.message || err);
    }
  }

  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          if (!ids || ids.length === 0) return data;
          try {
            const pipe = redis.pipeline();
            for (const id of ids) {
              pipe.get(`${sessionPrefix}:${type}-${id}`);
            }
            const results = await pipe.exec();
            for (let i = 0; i < ids.length; i++) {
              const id = ids[i];
              const rawVal = results[i];
              if (!rawVal) {
                data[id] = null;
                continue;
              }
              const rawStr = typeof rawVal === 'string' ? rawVal : JSON.stringify(rawVal);
              let value = JSON.parse(rawStr, BufferJSON.reviver);
              if (type === 'app-state-sync-key' && value) {
                value = proto.Message.AppStateSyncKeyData.fromObject(value);
              }
              data[id] = value;
            }
          } catch (err) {
            console.error(`⚠️ Redis keys.get error for ${type}:`, err.message || err);
          }
          return data;
        },
        set: async (data) => {
          try {
            const pipe = redis.pipeline();
            let count = 0;
            for (const category in data) {
              for (const id in data[category]) {
                const value = data[category][id];
                const key = `${sessionPrefix}:${category}-${id}`;
                if (value) {
                  const serialized = JSON.stringify(value, BufferJSON.replacer);
                  pipe.set(key, serialized);
                } else {
                  pipe.del(key);
                }
                count++;
              }
            }
            if (count > 0) {
              await pipe.exec();
            }
          } catch (err) {
            console.error('⚠️ Redis keys.set pipeline error:', err.message || err);
            throw err;
          }
        },
      },
    },
    saveCreds: () => writeData('creds', creds),
    clearSession: async () => {
      console.log('🧹 Clearing session from Redis...');
      try {
        // Delete creds first so a partial clear can never keep state.creds.registered = true
        await redis.del(`${sessionPrefix}:creds`);
        const keys = await redis.keys(`${sessionPrefix}:*`);
        if (keys && keys.length > 0) {
          for (let i = 0; i < keys.length; i += 50) {
            const batch = keys.slice(i, i + 50);
            const pipe = redis.pipeline();
            for (const k of batch) {
              pipe.del(k);
            }
            await pipe.exec();
          }
        }
      } catch (err) {
        console.error('Error clearing Redis session:', err);
        throw err;
      }
    },
  };
}
