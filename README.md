# sqlxs

批量 INSERT 辅助库：按行缓冲，定时或按行数刷库。适合高频写入 MySQL / 类 `?` 占位符的数据库。

**不支持** PostgreSQL（`$n`）和 Oracle（`:n`）风格占位符。

```
go get github.com/19910211/sqlxs
```

依赖：仅 `github.com/19910211/easyjson`。

## 快速使用

```go
import (
    "github.com/19910211/sqlxs"
)

// sqlConn 实现 sqlxs.SqlExec（如 go-zero sqlx.SqlConn、或自行包装 *sql.DB）
bi, err := sqlxs.NewBulkInserter(sqlConn,
    "INSERT INTO user (name, age) VALUES (?, ?)",
    sqlxs.WithMaxBulkRows(500),
    sqlxs.WithResultHandler(func(sql []byte, result sql.Result, err error) {
        if err != nil {
            // 注意：sql 只在回调期间有效，要留存请先 copy / strings.Clone
            log.Printf("bulk insert failed: %v", err)
        }
    }),
)
if err != nil {
    return err
}
defer bi.Flush()

_ = bi.Insert("alice", 20)
_ = bi.Insert("bob", 21)
```

默认约每秒 flush 一次；累计行数达到 `WithMaxBulkRows`（默认 1000）也会立即刷出。进程收到 `SIGINT` / `SIGTERM` 时会尝试 flush 未写出的数据。

## API

### BulkInserter

| 方法 / 选项 | 说明 |
|-------------|------|
| `NewBulkInserter(conn, stmt, opts...)` | 解析带 `VALUES (?,…)` 的 INSERT；可选 `ON DUPLICATE KEY` 等后缀 |
| `WithMaxBulkRows(n)` | 单批最大行数，默认 1000 |
| `WithResultHandler(fn)` | 构造时设置每批执行结果回调 |
| `Insert(args...)` | 追加一行（参数个数须与 `?` 一致） |
| `Flush()` | 立即刷出待写行 |
| `SetResultHandler(fn)` | 运行时更换回调 |
| `UpdateStmt(stmt)` | 换 INSERT 模板（会先 Flush） |
| `UpdateOrDelete(fn)` | 先 Flush，再执行你的更新/删除逻辑 |

`SqlExec`：

```go
type SqlExec interface {
    Exec(query string, args ...any) (sql.Result, error)
    ExecCtx(ctx context.Context, query string, args ...any) (sql.Result, error)
}
```

当前批量路径走 `Exec`（拼好的完整 SQL，无额外 args）。

### ResultHandler

```go
type ResultHandler func(sql []byte, result sql.Result, err error)
```

回调里的 `sql` 来自缓冲池，**回调返回后会被复用**。需要异步使用或落日志留存时，先拷贝。

### PeriodicalExecutor

通用周期执行器（`BulkInserter` 内部使用）。实现 `TaskContainer[T]` 后即可复用：

```go
type TaskContainer[T any] interface {
    AddTask(task T) bool // 返回 true 表示应立即 flush
    Execute(tasks []T)
    RemoveAll() []T
}
```

- `Add` / `Flush` / `Sync` / `Wait`
- 空闲约 `10 * interval` 后后台 goroutine 退出；再次 `Add` 会拉起

### 缓冲池

`GetBuf` / `PutBuf` / `BodyBuffer`：按 2 的幂复用 `[]byte`，单块上限 1MiB。一般业务只通过 `BulkInserter` 使用即可。

## 行为说明

1. `Insert` 把参数直接格式化进 SQL 文本（字符串会转义），再批量 `Exec`，不是驱动级 prepared batch。
2. 换表或改语句用 `UpdateStmt`；与业务更新/删除交错时用 `UpdateOrDelete`，避免读到未刷的插入。
3. `Wait` 会 Flush 并等待进行中的 Execute 结束。

## License

Apache-2.0，见 [LICENSE](LICENSE)。
