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
  if (url) return url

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
 * 只读模式（DB_READONLY=1）。
 *
 * 用于「同一个库被两个实例共用、其中一侧只读」的部署形态（典型：Docker 侧
 * 负责配置与上传，EdgeOne 侧只做对外浏览与 302 下载）。
 *
 * 为什么必须在驱动层硬拦，而不是只在前端藏掉按钮：sql 格式的 save() 是
 * 「全表 UPSERT + 删除本端不存在的行」，两个写者并发时必然互相覆盖 ——
 * 只读实例一旦触发一次保存，就会把主实例在这期间写入的改动整表回退。
 * 这里直接抛错，让调用方立刻失败，而不是静默改坏共享数据。
 */
function isReadonly(env?: any): boolean {
  const e = env || (typeof process !== "undefined" ? process.env : {}) || {}
  const v = String(e.DB_READONLY || "").trim().toLowerCase()
  return v === "1" || v === "true" || v === "yes" || v === "on"
}

function assertWritable(env: any, op: string): void {
  if (isReadonly(env)) {
    throw new Error(
      "[READONLY] 该实例已配置 DB_READONLY=1（只读），拒绝执行 " +
        op +
        "。配置写入请在主实例（Docker 侧）操作。"
    )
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
  _pool = createPool(config)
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
    assertWritable(env, "put")
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    await pool.query(
      "INSERT INTO `kv` (`key`, `value`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `value` = VALUES(`value`)",
      [key, value]
    )
  },

  async delete(key: string, env?: any): Promise<void> {
    assertWritable(env, "delete")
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
    assertWritable(env, "execute")
    const pool = await getPool(env)
    if (!pool) throw new Error("MySQL pool not available")

    await ensureSchema(pool, env)
    await pool.query(sql, params)
  },

  async batch(
    statements: Array<{ sql: string; params: any[] }>,
    env?: any
  ): Promise<void> {
    assertWritable(env, "batch")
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
