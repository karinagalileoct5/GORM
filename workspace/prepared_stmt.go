package gorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
)

type Stmt struct {
	*sql.Stmt
	Transaction bool
	prepared    chan struct{}
	prepareErr  error
}

type PreparedStmtDB struct {
	ConnPool
	Mux      sync.RWMutex
	Stmts    map[string]*Stmt
}

func (db *PreparedStmtDB) Close() {
	db.Mux.Lock()
	defer db.Mux.Unlock()
	for _, stmt := range db.Stmts {
		go stmt.Close()
	}
	db.Stmts = make(map[string]*Stmt)
}

func (db *PreparedStmtDB) GenerateSql(sql string) string {
	return sql
}

func isBadConnError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) {
		return true
	}
	type errorCode interface {
		Code() string
	}
	if errCode, ok := err.(errorCode); ok && errCode.Code() == "26000" {
		return true
	}
	errStr := err.Error()
	return strings.Contains(errStr, "26000") ||
		strings.Contains(errStr, "prepared statement") && strings.Contains(errStr, "does not exist") ||
		strings.Contains(errStr, "bad connection")
}

func (db *PreparedStmtDB) prepare(ctx context.Context, query string) (*Stmt, error) {
	db.Mux.RLock()
	if stmt, ok := db.Stmts[query]; ok {
		db.Mux.RUnlock()
		<-stmt.prepared
		if stmt.prepareErr != nil {
			return nil, stmt.prepareErr
		}
		return stmt, nil
	}
	db.Mux.RUnlock()

	db.Mux.Lock()
	// double check
	if stmt, ok := db.Stmts[query]; ok {
		db.Mux.Unlock()
		<-stmt.prepared
		if stmt.prepareErr != nil {
			return nil, stmt.prepareErr
		}
		return stmt, nil
	}

	stmt := &Stmt{prepared: make(chan struct{})}
	db.Stmts[query] = stmt
	db.Mux.Unlock()

	s, err := db.ConnPool.PrepareContext(ctx, query)
	if err != nil {
		stmt.prepareErr = err
		close(stmt.prepared)
		db.Mux.Lock()
		delete(db.Stmts, query)
		db.Mux.Unlock()
		return nil, err
	}

	stmt.Stmt = s
	close(stmt.prepared)
	return stmt, nil
}

func (db *PreparedStmtDB) ExecContext(ctx context.Context, query string, args ...interface{}) (result sql.Result, err error) {
	if db.ConnPool == nil {
		return nil, ErrInvalidDB
	}

	stmt, err := db.prepare(ctx, query)
	if err == nil {
		result, err = stmt.ExecContext(ctx, args...)
		if err != nil && isBadConnError(err) {
			db.Mux.Lock()
			if cachedStmt, ok := db.Stmts[query]; ok && cachedStmt == stmt {
				delete(db.Stmts, query)
			}
			db.Mux.Unlock()

			if stmt.Stmt != nil {
				_ = stmt.Stmt.Close()
			}

			stmt, err = db.prepare(ctx, query)
			if err == nil {
				result, err = stmt.ExecContext(ctx, args...)
			}
		}
	}
	return result, err
}

func (db *PreparedStmtDB) QueryContext(ctx context.Context, query string, args ...interface{}) (rows *sql.Rows, err error) {
	if db.ConnPool == nil {
		return nil, ErrInvalidDB
	}

	stmt, err := db.prepare(ctx, query)
	if err == nil {
		rows, err = stmt.QueryContext(ctx, args...)
		if err != nil && isBadConnError(err) {
			db.Mux.Lock()
			if cachedStmt, ok := db.Stmts[query]; ok && cachedStmt == stmt {
				delete(db.Stmts, query)
			}
			db.Mux.Unlock()

			if stmt.Stmt != nil {
				_ = stmt.Stmt.Close()
			}

			stmt, err = db.prepare(ctx, query)
			if err == nil {
				rows, err = stmt.QueryContext(ctx, args...)
			}
		}
	}
	return rows, err
}

func (db *PreparedStmtDB) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	if db.ConnPool == nil {
		return &sql.Row{}
	}

	stmt, err := db.prepare(ctx, query)
	if err == nil {
		row := stmt.QueryRowContext(ctx, args...)
		if err := row.Err(); err != nil && isBadConnError(err) {
			db.Mux.Lock()
			if cachedStmt, ok := db.Stmts[query]; ok && cachedStmt == stmt {
				delete(db.Stmts, query)
			}
			db.Mux.Unlock()

			if stmt.Stmt != nil {
				_ = stmt.Stmt.Close()
			}

			stmt, err = db.prepare(ctx, query)
			if err == nil {
				row = stmt.QueryRowContext(ctx, args...)
			}
		}
		return row
	}
	return &sql.Row{}
}

type PreparedStmtTX struct {
	Tx
	PreparedStmtDB *PreparedStmtDB
}

func (tx *PreparedStmtTX) Commit() error {
	return tx.Tx.Commit()
}

func (tx *PreparedStmtTX) Rollback() error {
	return tx.Tx.Rollback()
}

func (tx *PreparedStmtTX) ExecContext(ctx context.Context, query string, args ...interface{}) (result sql.Result, err error) {
	stmt, err := tx.PreparedStmtDB.prepare(ctx, query)
	if err == nil {
		s := tx.Tx.StmtContext(ctx, stmt.Stmt)
		result, err = s.ExecContext(ctx, args...)
		if err != nil && isBadConnError(err) {
			tx.PreparedStmtDB.Mux.Lock()
			if cachedStmt, ok := tx.PreparedStmtDB.Stmts[query]; ok && cachedStmt == stmt {
				delete(tx.PreparedStmtDB.Stmts, query)
			}
			tx.PreparedStmtDB.Mux.Unlock()

			if stmt.Stmt != nil {
				_ = stmt.Stmt.Close()
			}

			stmt, err = tx.PreparedStmtDB.prepare(ctx, query)
			if err == nil {
				s = tx.Tx.StmtContext(ctx, stmt.Stmt)
				result, err = s.ExecContext(ctx, args...)
			}
		}
	}
	return result, err
}

func (tx *PreparedStmtTX) QueryContext(ctx context.Context, query string, args ...interface{}) (rows *sql.Rows, err error) {
	stmt, err := tx.PreparedStmtDB.prepare(ctx, query)
	if err == nil {
		s := tx.Tx.StmtContext(ctx, stmt.Stmt)
		rows, err = s.QueryContext(ctx, args...)
		if err != nil && isBadConnError(err) {
			tx.PreparedStmtDB.Mux.Lock()
			if cachedStmt, ok := tx.PreparedStmtDB.Stmts[query]; ok && cachedStmt == stmt {
				delete(tx.PreparedStmtDB.Stmts, query)
			}
			tx.PreparedStmtDB.Mux.Unlock()

			if stmt.Stmt != nil {
				_ = stmt.Stmt.Close()
			}

			stmt, err = tx.PreparedStmtDB.prepare(ctx, query)
			if err == nil {
				s = tx.Tx.StmtContext(ctx, stmt.Stmt)
				rows, err = s.QueryContext(ctx, args...)
			}
		}
	}
	return rows, err
}

func (tx *PreparedStmtTX) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	stmt, err := tx.PreparedStmtDB.prepare(ctx, query)
	if err == nil {
		s := tx.Tx.StmtContext(ctx, stmt.Stmt)
		row := s.QueryRowContext(ctx, args...)
		if err := row.Err(); err != nil && isBadConnError(err) {
			tx.PreparedStmtDB.Mux.Lock()
			if cachedStmt, ok := tx.PreparedStmtDB.Stmts[query]; ok && cachedStmt == stmt {
				delete(tx.PreparedStmtDB.Stmts, query)
			}
			tx.PreparedStmtDB.Mux.Unlock()

			if stmt.Stmt != nil {
				_ = stmt.Stmt.Close()
			}

			stmt, err = tx.PreparedStmtDB.prepare(ctx, query)
			if err == nil {
				s = tx.Tx.StmtContext(ctx, stmt.Stmt)
				row = s.QueryRowContext(ctx, args...)
			}
		}
		return row
	}
	return &sql.Row{}
}

func (db *PreparedStmtDB) GetDBConn() (*sql.DB, error) {
	if dbConn, ok := db.ConnPool.(*sql.DB); ok {
		return dbConn, nil
	}
	if connVal, ok := db.ConnPool.(interface{ GetDBConn() (*sql.DB, error) }); ok {
		return connVal.GetDBConn()
	}
	return nil, ErrInvalidDB
}

func (tx *PreparedStmtTX) GetDBConn() (*sql.DB, error) {
	return tx.PreparedStmtDB.GetDBConn()
}
