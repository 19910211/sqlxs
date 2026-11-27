package sqlxs

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	"log"
)

const (
	flushInterval      = time.Second
	defaultMaxBulkRows = 1000
	valuesKeyword      = "values"
)

var emptyBulkStmt bulkStmt

type (
	SqlExec interface {
		Exec(query string, args ...any) (sql.Result, error)
		ExecCtx(ctx context.Context, query string, args ...any) (sql.Result, error)
	}

	// ResultHandler defines the method of result handlers.
	//
	// 第一个参数是本批拼好的 SQL，底层是缓冲池内存：Execute 一返回就 PutBuf 回池，
	// 下一批会原地覆盖它。它只在回调执行期间有效 —— 需要留存、入队或异步使用，
	// 必须先自己拷一份（[]byte 用 append/copy，转字符串用 strings.Clone），
	// 否则读到的是后续批次的内容。
	ResultHandler func([]byte, sql.Result, error)

	// Option configures a BulkInserter at construction time.
	Option func(*insertConfig)

	insertConfig struct {
		maxBulkRows   int
		resultHandler ResultHandler
	}

	// A BulkInserter is used to batch insert records.
	// Postgresql is not supported yet, because of the sql is formatted with symbol `$`.
	// Oracle is not supported yet, because of the sql is formatted with symbol `:`.
	BulkInserter struct {
		executor *PeriodicalExecutor[[]byte]
		inserter *dbInserter
		stmt     bulkStmt
		lock     sync.RWMutex // guards stmt
	}

	bulkStmt struct {
		prefix      string
		valueFormat string
		suffix      string
	}
)

// WithMaxBulkRows sets the maximum number of rows per batch. Defaults to 1000.
func WithMaxBulkRows(n int) Option {
	return func(cfg *insertConfig) {
		if n > 0 {
			cfg.maxBulkRows = n
		}
	}
}

// WithResultHandler sets the result handler at construction time.
func WithResultHandler(fn ResultHandler) Option {
	return func(cfg *insertConfig) {
		cfg.resultHandler = fn
	}
}

// NewBulkInserter returns a BulkInserter. opts may include WithMaxBulkRows and WithResultHandler.
func NewBulkInserter(sqlConn SqlExec, stmt string, opts ...Option) (*BulkInserter, error) {
	bkStmt, err := parseInsertStmt(stmt)
	if err != nil {
		return nil, err
	}

	cfg := &insertConfig{maxBulkRows: defaultMaxBulkRows}
	for _, o := range opts {
		o(cfg)
	}

	inserter := &dbInserter{
		sqlConn:       sqlConn,
		stmt:          bkStmt,
		maxBulkRows:   cfg.maxBulkRows,
		resultHandler: cfg.resultHandler,
	}

	return &BulkInserter{
		executor: NewPeriodicalExecutor[[]byte](flushInterval, inserter),
		inserter: inserter,
		stmt:     bkStmt,
	}, nil
}

// Flush flushes all the pending records.
func (bi *BulkInserter) Flush() {
	bi.executor.Flush()
}

// Insert inserts given args.
func (bi *BulkInserter) Insert(args ...any) error {
	bi.lock.RLock()
	defer bi.lock.RUnlock()

	value, err := format(bi.stmt.valueFormat, args...)
	if err != nil {
		return err
	}

	bi.executor.Add(value)

	return nil
}

// SetResultHandler sets the given handler.
func (bi *BulkInserter) SetResultHandler(handler ResultHandler) {
	bi.executor.Sync(func() {
		bi.inserter.resultHandler = handler
	})
}

// UpdateOrDelete runs update or delete queries, which flushes pending records first.
func (bi *BulkInserter) UpdateOrDelete(fn func()) {
	bi.executor.Flush()
	fn()
}

// UpdateStmt updates the insert statement.
func (bi *BulkInserter) UpdateStmt(stmt string) error {
	bkStmt, err := parseInsertStmt(stmt)
	if err != nil {
		return err
	}

	bi.lock.Lock()
	defer bi.lock.Unlock()

	// with write lock, it doesn't matter what's the order of setting bi.stmt and calling flush.
	bi.stmt = bkStmt
	bi.executor.Flush()
	bi.executor.Sync(func() {
		bi.inserter.stmt = bkStmt
	})

	return nil
}

var poolBytes = sync.Pool{New: func() any { return make([][]byte, 0, defaultMaxBulkRows) }}

func getPoolBytes() [][]byte {
	return poolBytes.Get().([][]byte)
}

type dbInserter struct {
	sqlConn       SqlExec
	stmt          bulkStmt
	maxBulkRows   int
	values        [][]byte
	resultHandler ResultHandler
}

func (in *dbInserter) AddTask(task []byte) bool {
	if in.values == nil {
		in.values = getPoolBytes()
	}

	in.values = append(in.values, task)
	return len(in.values) >= in.maxBulkRows
}

func (in *dbInserter) Execute(values [][]byte) {
	if len(values) == 0 {
		return
	}

	length := len(in.stmt.prefix)
	for _, value := range values {
		length += len(value) + 1
	}
	if len(in.stmt.suffix) > 0 {
		length += len(in.stmt.suffix) + 1
	}

	stmt := GetBuf(length)
	defer PutBuf(stmt) // 释放回缓冲池

	_, _ = stmt.WriteString(in.stmt.prefix)
	for i, value := range values {
		if len(value) > 0 {
			if i > 0 {
				_, _ = stmt.WriteString(",")
			} else {
				_, _ = stmt.WriteString(" ")
			}
			_, _ = stmt.Write(value)
		}
		values[i] = nil
		PutBuf(value) // 释放回缓冲池
	}
	poolBytes.Put(values[:0]) // 释放回缓冲池

	if len(in.stmt.suffix) > 0 {
		_, _ = stmt.WriteString(" ")
		_, _ = stmt.WriteString(in.stmt.suffix)
	}

	result, err := in.sqlConn.Exec(stmt.UnsafeString())
	if in.resultHandler != nil {
		// stmt 上面已 defer PutBuf，回调返回后即回池复用，详见 ResultHandler 注释。
		in.resultHandler(stmt, result, err)
	} else if err != nil {
		log.Printf("sql: %s, error: %s", stmt, err)
	}
}

func (in *dbInserter) RemoveAll() [][]byte {
	values := in.values
	in.values = nil
	return values
}

func parseInsertStmt(stmt string) (bulkStmt, error) {
	lower := strings.ToLower(stmt)
	pos := strings.Index(lower, valuesKeyword)
	if pos <= 0 {
		return emptyBulkStmt, fmt.Errorf("bad sql: %q", stmt)
	}

	var columns int
	right := strings.LastIndexByte(lower[:pos], ')')
	if right > 0 {
		left := strings.LastIndexByte(lower[:right], '(')
		if left > 0 {
			values := lower[left+1 : right]
			values = strings.Map(func(r rune) rune {
				if r == ' ' || r == '\t' || r == '\r' || r == '\n' {
					return -1
				}
				return r
			}, values)
			fields := strings.FieldsFunc(values, func(r rune) bool {
				return r == ','
			})
			columns = len(fields)
		}
	}

	var variables int
	var valueFormat string
	var suffix string
	left := strings.IndexByte(lower[pos:], '(')
	if left > 0 {
		right = strings.IndexByte(lower[pos+left:], ')')
		if right > 0 {
			values := lower[pos+left : pos+left+right]
			for _, x := range values {
				if x == '?' {
					variables++
				}
			}
			valueFormat = stmt[pos+left : pos+left+right+1]
			suffix = strings.TrimSpace(stmt[pos+left+right+1:])
		}
	}

	if variables == 0 {
		return emptyBulkStmt, fmt.Errorf("no variables: %q", stmt)
	}
	if columns > 0 && columns != variables {
		return emptyBulkStmt, fmt.Errorf("columns and variables mismatch: %q", stmt)
	}

	return bulkStmt{
		prefix:      stmt[:pos+len(valuesKeyword)],
		valueFormat: valueFormat,
		suffix:      suffix,
	}, nil
}
