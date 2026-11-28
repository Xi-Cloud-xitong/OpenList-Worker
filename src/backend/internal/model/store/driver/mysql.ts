/**
 * MySQL 驱动（Node.js 容器模式）
 * 
 * 通过 mysql2/promise 动态加载，仅在 Node.js 运行时可用。
 * 
 * 环境变量：
 * - MYSQL_URLS（优先，连接串）
 * - MYSQL_HOST, MYSQL_PORT, MYSQL_USER, MYSQL_PASS, MYSQL_NAME
 */
import type { Driver } from "../types"
import { buildDdl, getTablePrefix, KV_SCHEMA_MYSQL } from "../schema"

function isNode(): boolean {
  return typeof process !== "undefined" && process.release?.name === "node"
}

function getMysqlConfig(env: any): any | null {
  const e = env || (typeof process !== "undefined" ? process.env : {}) || {}
  const url = e?.MYSQL_URLS
  if (url) {
    // 连接串形式：解析成字段，便于与下面的连接参数合并。
    // 密码里可能含 # / @ 等字符，必须走 URL 的百分号编码。
    try {
      const u = new URL(String(url))
      return {
        host: u.hostname,
        port: u.port ? Number(u.port) : 3306,
        user: decodeURIComponent(u.username),
        password: decodeURIComponent(u.password),
        database: u.pathname.replace(/^\//, ""),
      }
    } catch {
      return String(url)
    }
  }

  const host = e?.MYSQL_HOST
  if (!host) return null
  return {
    host,
    port: Number(e?.MYSQL_PORT || 3306),
    user: e?.MYSQL_USER || "",
    password: e?.MYSQL_PASS || "",
    database: e?.MYSQL_NAME || "",
  }
}

/**
 * 连接池参数（与 Go 侧共用库时必须显式约定的部分）。
 *
 * - dateStrings: DATETIME 原样返回 'YYYY-MM-DD HH:mm:ss' 字符串。
 *   否则 mysql2 会返回 Date 对象，写回时又要转成 ISO 8601，而 MySQL 的
 *   DATETIME 不接受带 T/Z 的形式（严格模式 1292）。原样往返最不容易出错。
 * - charset: utf8mb4，避免中文挂载路径/备注乱码。
 * - timezone: "Z"，与 serializeColumn 里按 UTC 格式化 DATETIME 保持一致。
 */
function buildPoolOptions(base: any, env: any): any {
  const e = env || (typeof process !== "undefined" ? process.env : {}) || {}
  const sslFlag = String(e?.MYSQL_SSL || "").trim().toLowerCase()
  const useSsl = sslFlag === "1" || sslFlag === "true" || sslFlag === "yes" || sslFlag === "on"
  return {
    ...base,
    charset: "utf8mb4",
    dateStrings: true,
    timezone: "Z",
    connectTimeout: Number(e?.MYSQL_CONNECT_TIMEOUT || 10000),
    connectionLimit: Number(e?.MYSQL_CONNECTION_LIMIT || 4),
    waitForConnections: true,
    queueLimit: 0,
    enableKeepAlive: true,
    ...(useSsl ? { ssl: { rejectUnauthorized: false } } : {}),
  }
}

let _pool: any = null
let _poolKey: string | null = null

async function getPool(env: any): Promise<any | null> {
  const config = getMysqlConfig(env)
  if (!config) return null
  const key = JSON.stringify(config)
  if (_pool && _poolKey === key) return _pool
  
  // 动态 import，避免打包到 Workers。
  // 注意：这里必须是**字面量**说明符。写成 `const s = "mysql2/promise";
  // await import(s)` 会让打包器无法静态解析，产物里留下一条运行时
  // import("mysql2/promise")；而 EdgeOne Node 云函数目录下没有 node_modules，
  // 于是运行时报 "Cannot find package 'mysql2'"。字面量形式才能让
  // scripts/build-edge.mjs 把它真正内联进 cloud-functions 产物。
  const { createPool } = await import("mysql2/promise")
  _pool = createPool(buildPoolOptions(config, env))
  _poolKey = key
  return _pool
}

let _schemaInitedPrefix: string | null = null

async function ensureSchema(pool: any, env?: any): Promise<void> {
  const prefix = getTablePrefix(env)
  if (_schemaInitedPrefix === prefix) return
  // KV 表（map/key 格式）+ 列式表（sql 格式）一并创建
  for (const ddl of [...KV_SCHEMA_MYSQL, ...buildDdl("mysql", env)]) {
    await pool.query(ddl)
  }
  _schemaInitedPrefix = prefix
}

export const mysqlDriver: Driver = {
  name: "mysql",

  async isAvailable(env?: any): Promise<boolean> {
    if (!isNode()) return false
    return getMysqlConfig(env) != null
  },

  async init(env?: any): Promise<void> {
    const pool = await getPool(env)
    if (pool) await ensureSchema(pool)
  },

  async get(key: string, env?: any): Promise<string | null> {
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    const [rows]: any[] = await pool.query(
      "SELECT `value` FROM `kv` WHERE `key` = ?",
      [key]
    )
    return rows?.[0]?.value || null
  },

  async put(key: string, value: string, env?: any): Promise<void> {
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    await pool.query(
      "INSERT INTO `kv` (`key`, `value`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `value` = VALUES(`value`)",
      [key, value]
    )
  },

  async delete(key: string, env?: any): Promise<void> {
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    await pool.query("DELETE FROM `kv` WHERE `key` = ?", [key])
  },

  async list(prefix: string, env?: any): Promise<string[]> {
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    const [rows]: any[] = await pool.query(
      "SELECT `key` FROM `kv` WHERE `key` LIKE ? ORDER BY `key`",
      [`${prefix}%`]
    )
    return (rows || []).map((r: any) => r.key)
  },

  async query(sql: string, params: any[], env?: any): Promise<any[]> {
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    const [rows]: any[] = await pool.query(sql, params)
    return rows || []
  },

  async execute(sql: string, params: any[], env?: any): Promise<void> {
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    await pool.query(sql, params)
  },

  async batch(
    statements: Array<{ sql: string; params: any[] }>,
    env?: any
  ): Promise<void> {
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    const conn = await pool.getConnection()
    try {
      await conn.beginTransaction()
      for (const stmt of statements) {
        await conn.query(stmt.sql, stmt.params)
      }
      await conn.commit()
    } catch (err) {
      try {
        await conn.rollback()
      } catch {}
      throw err
    } finally {
      conn.release()
    }
  },

  async health(env?: any): Promise<any> {
    if (!isNode()) {
      return {
        configured: false,
        connected: false,
        platform: "MySQL (mysql2)",
        mode: "mysql",
        error: "MySQL backend requires Node.js runtime",
      }
    }
    
    const config = getMysqlConfig(env)
    if (!config) {
      return {
        configured: false,
        connected: false,
        platform: "MySQL (mysql2)",
        mode: "mysql",
        error: "MySQL config not found (expected MYSQL_URLS or MYSQL_HOST)",
      }
    }
    
    try {
      const pool = await getPool(env)
      await pool.query("SELECT 1")
      return {
        configured: true,
        connected: true,
        platform: "MySQL (mysql2)",
        mode: "mysql",
      }
    } catch (err: any) {
      // 连接级故障（网络/授权/握手）时丢弃池，下一次请求重建。
      // 否则一个坏连接会在这个 isolate 的整个生命周期里持续失败。
      const code = String(err?.code || "")
      if (
        code === "ECONNREFUSED" ||
        code === "ETIMEDOUT" ||
        code === "ECONNRESET" ||
        code === "PROTOCOL_CONNECTION_LOST" ||
        code === "ER_ACCESS_DENIED_ERROR" ||
        code === "EHOSTUNREACH" ||
        code === "ENOTFOUND"
      ) {
        _pool = null
        _poolKey = null
      }
      return {
        configured: true,
        connected: false,
        platform: "MySQL (mysql2)",
        mode: "mysql",
        error: err?.message || String(err),
      }
    }
  },
}
