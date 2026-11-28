/**
 * SQL 格式适配器（列式表，与 Go 后端完全一致）。
 *
 * 每个字段对应一列，表结构由 schema.ts 的 TABLES 定义。字段名对齐 Go 的
 * json tag，表名通过 TABLE_SQL_NAMES 映射为 Go 的复数名并加上固定前缀 "x_"
 * 前缀（默认 x_），因此 D1 / MySQL 中的表结构与 Go 的 GORM 建表结果一致。
 */
import type { FormatAdapter, Driver } from "../types"
import {
  TABLE_NAMES,
  TABLE_KEY,
  TABLES,
  TableName,
  tableSqlName,
  rowToEntity,
  entityToRow,
} from "../schema"

const INIT_MARK = "openlist_config"

/**
 * 单条 SQL 语句允许的绑定参数上限。
 *
 * Cloudflare D1 的「Maximum bound parameters per query」为 100（DO 的 SQLite
 * 同一限制），超过即报 `D1_ERROR: too many SQL variables`。
 *
 * 批量 UPSERT 每行一条语句（参数数 = 列数，最多 22），不会触发；真正会超限的
 * 只有本文件底部「删除本端已移除的行」用的 `NOT IN (?...)`：它必须把该表全部
 * 保留键塞进同一条语句，而默认配置里 settings 就有 114 条，首次初始化直接 500
 * （issue #180）。
 */
const MAX_BIND_PARAMS = 100

function quote(name: string): string {
  return "`" + name + "`"
}

/**
 * 生成 UPSERT 语句。
 *
 * SQLite（D1 / DO）与 MySQL 语法不同，必须按方言分支：
 *   - SQLite: INSERT OR REPLACE INTO ...
 *   - MySQL:  INSERT INTO ... ON DUPLICATE KEY UPDATE ...
 *
 * 驱动名即方言标识：d1 / do 为 SQLite，mysql 为 MySQL。
 */
function upsertSql(
  table: string,
  columns: string[],
  params: any[],
  driver: Driver,
): { sql: string; params: any[] } {
  const cols = columns.map((c) => quote(c)).join(", ")
  const placeholders = columns.map(() => "?").join(", ")

  if (driver.name === "mysql") {
    // MySQL 无 INSERT OR REPLACE；用 ON DUPLICATE KEY UPDATE 覆盖全部非主键列。
    // 主键列不参与 UPDATE（写回自身无意义），其余列以 VALUES(col) 覆盖。
    const updates = columns
      .slice(1)
      .map((c) => `${quote(c)} = VALUES(${quote(c)})`)
      .join(", ")
    const sql = updates
      ? `INSERT INTO ${table} (${cols}) VALUES (${placeholders}) ON DUPLICATE KEY UPDATE ${updates}`
      : `INSERT INTO ${table} (${cols}) VALUES (${placeholders})`
    return { sql, params }
  }

  return {
    sql: `INSERT OR REPLACE INTO ${table} (${cols}) VALUES (${placeholders})`,
    params,
  }
}

/** 带前缀+复数的完整表名（含反引号）。 */
function qn(table: TableName, env?: any): string {
  return quote(tableSqlName(table, env))
}

/** 列名列表（含反引号）。 */
function cols(table: TableName): string {
  return TABLES[table].columns.map((c) => quote(c.name)).join(", ")
}

/**
 * 读取某表当前的主键集合（统一字符串化，避免数字/字符串主键比较失真）。
 *
 * 只在大表删除已移除行时使用：`NOT IN` 的分片在语义上不可行（把保留键拆成
 * 多片后，每片都会把其余片的保留行当成"已移除"删掉），因此改为先取现有主键、
 * 在内存里求差集，再按 `IN` 分片删除。
 */
async function listKeys(
  driver: Driver,
  table: TableName,
  keyCol: string,
  env?: any,
): Promise<string[]> {
  if (!driver.query) return []
  const rows = await driver.query(
    `SELECT ${quote(keyCol)} AS k FROM ${qn(table, env)}`,
    [],
    env,
  )
  return (rows || [])
    .map((r: any) => (r?.k === undefined || r?.k === null ? "" : String(r.k)))
    .filter((k: string) => k !== "")
}


/**
 * 本次 load 的快照（按表 / 主键 / 行内容）。
 *
 * 用 WeakMap 挂在 db 对象上，而不是塞进对象属性：db 会被上层随意展开、
 * 序列化、深拷贝，混进一个快照字段既容易被污染，也会让 KV 格式的 JSON 变大。
 */
type TableSnapshot = Record<string, Record<string, string>>
const baselineByDb = new WeakMap<object, TableSnapshot>()

function snapshotOf(db: any): TableSnapshot {
  const snap: TableSnapshot = {}
  for (const table of TABLE_NAMES) {
    const rows: Record<string, string> = {}
    for (const entity of db?.[table] || []) {
      const key = entity?.[TABLE_KEY[table]]
      if (key === undefined || key === null) continue
      rows[String(key)] = JSON.stringify(entity)
    }
    snap[table] = rows
  }
  return snap
}

function readBaseline(db: any): TableSnapshot | null {
  return db && typeof db === "object" ? baselineByDb.get(db) || null : null
}

function writeBaseline(db: any): void {
  if (db && typeof db === "object") baselineByDb.set(db, snapshotOf(db))
}

export const sqlFormat: FormatAdapter = {
  name: "sql",

  async load(driver: Driver, env?: any): Promise<any | null> {
    if (!driver.query) {
      throw new Error(`Driver ${driver.name} does not support SQL queries`)
    }

    // 检查是否已初始化（schema_info 为 TS 内部标记表，不加前缀）
    const marks = await driver.query(
      "SELECT v FROM schema_info WHERE k = ?",
      [INIT_MARK],
      env,
    )
    if (!marks || marks.length === 0) return null

    const out: Record<string, any> = {}

    for (const table of TABLE_NAMES) {
      const rows = await driver.query(`SELECT * FROM ${qn(table, env)}`, [], env)
      out[table] = rows.map((r: any) => rowToEntity(table, r))
    }

    // 记录本次加载的快照，save() 靠它做增量写入
    writeBaseline(out)

    return out
  },

  async save(data: any, driver: Driver, env?: any): Promise<boolean> {
    if (!driver.batch) {
      throw new Error(`Driver ${driver.name} does not support batch operations`)
    }

    const statements: Array<{ sql: string; params: any[] }> = []

    // ── 增量写入（多实例共用一个库时的关键）─────────────────────────
    //
    // 历史实现是「UPSERT 每张表的每一行 + 删除本端不存在的行」。单实例没问题，
    // 但同一个库被两个实例共用时（典型：Docker 侧写入配置与上传，EdgeOne 侧
    // 对外浏览与 302 下载）必然互相覆盖：一侧保存时会把另一侧这期间写入的行
    // 整表回退，DELETE 还会直接删掉对方新增的行。
    //
    // 改成「与本次 load 的快照做差」：
    //   1) 只有内容真的变了的行才发 UPSERT（绝大多数行完全不动）；
    //   2) 只删除「加载时存在、现在被删掉」的行，绝不删别的实例新增的行。
    // 两个写者于是各自只影响自己改过的行。同一行被双方同时修改时仍是后写覆盖
    // —— 表里没有版本列，这一点无法在应用层完全避免，但影响面从「整库」缩到「单行」。
    const baseline = readBaseline(data)

    for (const table of TABLE_NAMES) {
      const keyCol = TABLE_KEY[table]
      const entities: any[] = data?.[table] || []
      const baseMap = baseline?.[table] || null
      const seen = new Set<string>()

      for (const entity of entities) {
        const pk = entity?.[keyCol]
        const pkStr = pk === undefined || pk === null ? null : String(pk)
        if (pkStr !== null) seen.add(pkStr)

        // 有快照且该行内容未变 → 跳过，避免无意义地覆盖别人的改动
        if (baseMap && pkStr !== null && baseMap[pkStr] === JSON.stringify(entity)) {
          continue
        }

        const { columns, values } = entityToRow(
          table,
          entity,
          driver.name === "mysql" ? "mysql" : "sqlite",
        )
        const upsert = upsertSql(qn(table, env), columns, values, driver)
        statements.push({ sql: upsert.sql, params: upsert.params })
      }

      // 只删除「本端加载时有、现在没了」的行。
      // 没有快照时（内存新建库/首次写入）一律不删：此时无法区分「本端删除」
      // 与「别的实例新增」，宁可不删也不要误伤共享数据。
      if (baseMap) {
        const stale = Object.keys(baseMap).filter((k) => !seen.has(k))
        for (let i = 0; i < stale.length; i += MAX_BIND_PARAMS) {
          const group = stale.slice(i, i + MAX_BIND_PARAMS)
          statements.push({
            sql: `DELETE FROM ${qn(table, env)} WHERE ${quote(keyCol)} IN (${group
              .map(() => "?")
              .join(", ")})`,
            params: group,
          })
        }
      }
    }

    // 标记已初始化（方言兼容的 UPSERT）
    statements.push(
      upsertSql(
        quote("schema_info"),
        ["k", "v"],
        [INIT_MARK, String(Date.now())],
        driver,
      ),
    )

    await driver.batch(statements, env)
    // 写成功后刷新快照：同一个 db 对象可能被连续保存多次
    writeBaseline(data)
    return true
  },

  async getTable(table: string, driver: Driver, env?: any): Promise<any[]> {
    if (!driver.query) {
      throw new Error(`Driver ${driver.name} does not support SQL queries`)
    }
    const t = table as TableName
    const rows = await driver.query(`SELECT * FROM ${qn(t, env)}`, [], env)
    return rows.map((r: any) => rowToEntity(t, r))
  },

  async saveTable(
    table: string,
    records: any[],
    driver: Driver,
    env?: any,
  ): Promise<void> {
    if (!driver.batch) {
      throw new Error(`Driver ${driver.name} does not support batch operations`)
    }
    const t = table as TableName

    // 注意：这里**不能**先 DELETE 整表。
    // 与 Go 实例共用一个库时，整表 DELETE 会瞬间清空对方的数据（哪怕下一句
    // 就重新插入，中间也存在空窗，且对方并发写入的行会被直接抹掉）。
    // 删除语义只能由 save() 走「快照差集」完成；本方法只做 UPSERT。
    const statements: Array<{ sql: string; params: any[] }> = []

    for (const entity of records) {
      const { columns, values } = entityToRow(
        t,
        entity,
        driver.name === "mysql" ? "mysql" : "sqlite",
      )
      const placeholders = columns.map(() => "?").join(", ")
      const sql = `INSERT INTO ${qn(t, env)} (${columns
        .map((c) => quote(c))
        .join(", ")}) VALUES (${placeholders})`
      statements.push({ sql, params: values })
    }

    await driver.batch(statements, env)
  },

  async getRecord(
    table: string,
    key: string,
    driver: Driver,
    env?: any,
  ): Promise<any | null> {
    if (!driver.query) {
      throw new Error(`Driver ${driver.name} does not support SQL queries`)
    }
    const t = table as TableName
    const keyCol = TABLE_KEY[t]
    const rows = await driver.query(
      `SELECT * FROM ${qn(t, env)} WHERE ${quote(keyCol)} = ?`,
      [key],
      env,
    )
    return rows.length > 0 ? rowToEntity(t, rows[0]) : null
  },

  async saveRecord(
    table: string,
    key: string,
    record: any,
    driver: Driver,
    env?: any,
  ): Promise<void> {
    if (!driver.execute) {
      throw new Error(`Driver ${driver.name} does not support SQL execution`)
    }
    const t = table as TableName
    void key

    const { columns, values } = entityToRow(t, record)
    // 方言兼容的 UPSERT（SQLite: INSERT OR REPLACE / MySQL: ON DUPLICATE KEY UPDATE）
    const { sql } = upsertSql(qn(t, env), columns, values, driver)

    await driver.execute(sql, values, env)
  },

  async deleteRecord(
    table: string,
    key: string,
    driver: Driver,
    env?: any,
  ): Promise<void> {
    if (!driver.execute) {
      throw new Error(`Driver ${driver.name} does not support SQL execution`)
    }
    const t = table as TableName
    const keyCol = TABLE_KEY[t]
    await driver.execute(
      `DELETE FROM ${qn(t, env)} WHERE ${quote(keyCol)} = ?`,
      [key],
      env,
    )
  },
}
