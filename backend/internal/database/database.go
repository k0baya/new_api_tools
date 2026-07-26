package database

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/new-api-tools/backend/internal/config"
	"github.com/new-api-tools/backend/internal/logger"

	_ "github.com/ClickHouse/clickhouse-go/v2"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// Manager handles database connections and operations
type Manager struct {
	DB     *sqlx.DB
	Config *config.Config
	IsPG   bool
	IsCH   bool
}

// LogSourceMetadata describes the physical source selected for log reads without
// exposing its DSN or credentials. Channel cooldown uses it to fail closed when
// an explicitly configured log database is unavailable or changes underneath a
// persisted scan cursor.
type LogSourceMetadata struct {
	Identity   string
	Configured bool
	Fallback   bool
}

// ResolvedLogSource binds the configured endpoint identity to the concrete
// relation resolved by the database session. QualifiedTable is generated from
// quoted server metadata and is safe to embed in read-only SQL statements.
type ResolvedLogSource struct {
	Identity       string
	QualifiedTable string
}

// Global database manager
var mgr *Manager

// Global log database manager. Points at the dedicated log DB (LOG_SQL_DSN) when
// configured, otherwise aliases the main manager (mgr). Queries against the
// `logs` table go through GetLog(); everything else uses Get().
var logMgr *Manager

var logSourceMetadata LogSourceMetadata

// Init creates and configures the database connection pool
func Init(cfg *config.Config) (*Manager, error) {
	driverName := cfg.DriverName()
	dsn := cfg.DSN()

	if dsn == "" {
		return nil, fmt.Errorf("SQL_DSN environment variable is required")
	}

	db, err := sqlx.Connect(driverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("database connection failed: %w", err)
	}

	// Configure connection pool
	maxOpen := cfg.DBMaxOpenConns
	if maxOpen <= 0 {
		maxOpen = 50
	}
	maxIdle := cfg.DBMaxIdleConns
	if maxIdle <= 0 {
		maxIdle = 15
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(3 * time.Minute)

	isPG := cfg.DatabaseEngine == config.PostgreSQL

	mgr = &Manager{
		DB:     db,
		Config: cfg,
		IsPG:   isPG,
	}
	mainSourceIdentity := databaseSourceIdentity(driverName, dsn)

	// Log connection info
	engineStr := "MySQL"
	if isPG {
		engineStr = "PostgreSQL"
	}
	logger.L.DBConnected(engineStr, extractHost(dsn), extractDB(dsn))

	// Initialize the log database connection (or alias the main one).
	if err := initLogDB(cfg, maxOpen, maxIdle, mainSourceIdentity); err != nil {
		return nil, err
	}

	return mgr, nil
}

// initLogDB sets up logMgr. When LOG_SQL_DSN is unset or identical to the main
// DSN, the log manager simply aliases mgr (zero extra connections). Otherwise it
// opens a dedicated pool against the log database.
func initLogDB(cfg *config.Config, maxOpen, maxIdle int, mainSourceIdentity string) error {
	if !cfg.HasSeparateLogDB() {
		logMgr = mgr
		logSourceMetadata = LogSourceMetadata{Identity: mainSourceIdentity}
		return nil
	}

	driverName := cfg.LogDriverName()
	dsn := cfg.LogDSN()

	db, err := sqlx.Connect(driverName, dsn)
	if err != nil {
		// 日志库是增强功能（读独立的 logs 库），连不上时绝不能拖垮整个后端。
		// 优雅降级：回退到主库（日志类查询将读主库那张可能已冻结的 logs 表），
		// 并告警提示用户修复网络/DSN（通常重跑 setup-log-db.sh 即可）。
		logger.L.Warn(fmt.Sprintf("日志库连接失败，已降级为读取主库（日志/流量可能为空）: %v", err), logger.CatSystem)
		logMgr = mgr
		logSourceMetadata = LogSourceMetadata{
			Identity:   databaseSourceIdentity(driverName, dsn),
			Configured: true,
			Fallback:   true,
		}
		return nil
	}

	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(3 * time.Minute)

	isPG := cfg.LogDatabaseEngine == config.PostgreSQL
	isCH := cfg.LogDatabaseEngine == config.ClickHouse

	logMgr = &Manager{
		DB:     db,
		Config: cfg,
		IsPG:   isPG,
		IsCH:   isCH,
	}
	logSourceMetadata = LogSourceMetadata{
		Identity:   databaseSourceIdentity(driverName, dsn),
		Configured: true,
	}

	engineStr := "MySQL"
	if isCH {
		engineStr = "ClickHouse"
	} else if isPG {
		engineStr = "PostgreSQL"
	}
	logger.L.DBConnected(engineStr+" [日志库]", extractHost(dsn), extractDB(dsn))

	return nil
}

// Get returns the global database manager
func Get() *Manager {
	if mgr == nil {
		panic("database not initialized, call database.Init() first")
	}
	return mgr
}

// GetLog returns the manager for the log database. It is the dedicated log DB
// when LOG_SQL_DSN is configured, otherwise it falls back to the main manager.
// Use this for any query that reads the `logs` table.
func GetLog() *Manager {
	if logMgr == nil {
		// Init not called, or log DB not wired — fall back to main manager.
		return Get()
	}
	return logMgr
}

// GetLogSourceMetadata returns a copy of the credential-free log source
// metadata selected during database initialization.
func GetLogSourceMetadata() LogSourceMetadata {
	return logSourceMetadata
}

// SetForTesting overrides the package-level manager. Tests use this to inject
// an in-memory SQLite backend or a stub Manager — production code never calls it.
func SetForTesting(m *Manager) {
	mgr = m
	logMgr = m
	driverName := "unknown"
	if m != nil && m.DB != nil {
		driverName = m.DB.DriverName()
	}
	logSourceMetadata = LogSourceMetadata{Identity: "test:" + driverName}
}

// SetLogForTesting overrides only the log manager and its source metadata.
// It allows failure-path tests to model dedicated-source fallback and source
// replacement without opening production-style connections.
func SetLogForTesting(m *Manager, metadata LogSourceMetadata) {
	logMgr = m
	logSourceMetadata = metadata
}

// Close closes the database connection(s)
func Close() error {
	// Close the dedicated log DB first if it is a distinct connection.
	if logMgr != nil && logMgr != mgr && logMgr.DB != nil {
		_ = logMgr.DB.Close()
	}
	if mgr != nil && mgr.DB != nil {
		logger.L.DBDisconnected("正常关闭")
		return mgr.DB.Close()
	}
	return nil
}

// Ping checks the database connection
func (m *Manager) Ping() error {
	return m.DB.Ping()
}

// QueryWithTimeout executes a query with a context timeout
func (m *Manager) QueryWithTimeout(timeout time.Duration, query string, args ...interface{}) ([]map[string]interface{}, error) {
	return m.QueryWithContextTimeout(context.Background(), timeout, query, args...)
}

// QueryWithContextTimeout executes a query with a timeout derived from parent.
func (m *Manager) QueryWithContextTimeout(parent context.Context, timeout time.Duration, query string, args ...interface{}) ([]map[string]interface{}, error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	rows, err := m.DB.QueryxContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []map[string]interface{}
	for rows.Next() {
		row := make(map[string]interface{})
		if err := rows.MapScan(row); err != nil {
			return nil, err
		}
		for k, v := range row {
			if b, ok := v.([]byte); ok {
				row[k] = string(b)
			}
		}
		results = append(results, row)
	}

	return results, rows.Err()
}

// Query executes a query that returns rows
func (m *Manager) Query(query string, args ...interface{}) ([]map[string]interface{}, error) {
	rows, err := m.DB.Queryx(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []map[string]interface{}
	for rows.Next() {
		row := make(map[string]interface{})
		if err := rows.MapScan(row); err != nil {
			return nil, err
		}
		// Convert []byte to string for readability
		for k, v := range row {
			if b, ok := v.([]byte); ok {
				row[k] = string(b)
			}
		}
		results = append(results, row)
	}

	return results, rows.Err()
}

// QueryOne executes a query that returns a single row
func (m *Manager) QueryOne(query string, args ...interface{}) (map[string]interface{}, error) {
	rows, err := m.Query(query, args...)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return rows[0], nil
}

// QueryOneWithTimeout executes a query with a context timeout that returns a single row
func (m *Manager) QueryOneWithTimeout(timeout time.Duration, query string, args ...interface{}) (map[string]interface{}, error) {
	return m.QueryOneWithContextTimeout(context.Background(), timeout, query, args...)
}

// QueryOneWithContextTimeout executes a parent-context-derived timeout query that returns a single row.
func (m *Manager) QueryOneWithContextTimeout(parent context.Context, timeout time.Duration, query string, args ...interface{}) (map[string]interface{}, error) {
	rows, err := m.QueryWithContextTimeout(parent, timeout, query, args...)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return rows[0], nil
}

// Execute runs a query that doesn't return rows (INSERT, UPDATE, DELETE)
func (m *Manager) Execute(query string, args ...interface{}) (int64, error) {
	result, err := m.DB.Exec(query, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// ExecuteDDL runs a DDL statement (CREATE, ALTER, DROP)
// For PostgreSQL, this uses a separate connection for CONCURRENTLY operations
func (m *Manager) ExecuteDDL(query string) error {
	if m.IsPG {
		// PostgreSQL DDL with CONCURRENTLY needs its own connection
		ctx := context.Background()
		conn, err := m.DB.DB.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		_, err = conn.ExecContext(ctx, query)
		return err
	}

	_, err := m.DB.Exec(query)
	return err
}

// Placeholder returns the correct placeholder for the database engine.
// MySQL and ClickHouse use ?, PostgreSQL uses $1, $2, etc.
func (m *Manager) Placeholder(index int) string {
	if m.IsPG {
		return fmt.Sprintf("$%d", index)
	}
	return "?"
}

// RebindQuery converts ? placeholders to $1, $2 for PostgreSQL
func (m *Manager) RebindQuery(query string) string {
	if m.IsCH {
		return query
	}
	return m.DB.Rebind(query)
}

// QuoteIdentifier quotes a single column or table identifier for the current SQL dialect.
func (m *Manager) QuoteIdentifier(name string) string {
	if m.IsPG {
		escaped := strings.ReplaceAll(name, `"`, `""`)
		return fmt.Sprintf(`"%s"`, escaped)
	}
	return fmt.Sprintf("`%s`", strings.ReplaceAll(name, "`", "``"))
}

// StringAggDistinct returns a comma-separated distinct string aggregation expression.
func (m *Manager) StringAggDistinct(expr string) string {
	if m.IsPG {
		return fmt.Sprintf("STRING_AGG(DISTINCT %s, ',')", expr)
	}
	if m.IsCH {
		return fmt.Sprintf("arrayStringConcat(arraySort(groupUniqArray(%s)), ',')", expr)
	}
	return fmt.Sprintf("GROUP_CONCAT(DISTINCT %s)", expr)
}

// CountDistinctNonEmpty returns a distinct count expression that ignores empty strings.
func (m *Manager) CountDistinctNonEmpty(expr string) string {
	if m.IsCH {
		return fmt.Sprintf("uniqExactIf(%s, length(%s) > 0)", expr, expr)
	}
	return fmt.Sprintf("COUNT(DISTINCT NULLIF(%s, ''))", expr)
}

// TableExists checks if a table exists in the database
func (m *Manager) TableExists(tableName string) (bool, error) {
	var query string
	if m.IsPG {
		query = `SELECT 1 FROM information_schema.tables WHERE table_name = $1 LIMIT 1`
	} else {
		query = `SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ? LIMIT 1`
	}

	row, err := m.QueryOne(query, tableName)
	if err != nil {
		return false, err
	}
	return row != nil, nil
}

// ColumnExists checks if a column exists in a table
func (m *Manager) ColumnExists(tableName, columnName string) bool {
	var query string
	if m.IsPG {
		query = `SELECT 1 FROM information_schema.columns WHERE table_name = $1 AND column_name = $2 LIMIT 1`
	} else {
		query = `SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ? LIMIT 1`
	}

	row, err := m.QueryOne(query, tableName, columnName)
	if err != nil {
		return false
	}
	return row != nil
}

// Helper functions to extract connection info from DSN (for logging)

func extractHost(dsn string) string {
	// PostgreSQL: postgres://user:pass@host:port/db
	if strings.Contains(dsn, "@") {
		parts := strings.Split(dsn, "@")
		if len(parts) > 1 {
			hostPart := parts[len(parts)-1]
			// Remove /database and ?params
			if idx := strings.Index(hostPart, "/"); idx > 0 {
				hostPart = hostPart[:idx]
			}
			// Remove tcp(...) wrapper for MySQL
			hostPart = strings.TrimPrefix(hostPart, "tcp(")
			hostPart = strings.TrimSuffix(hostPart, ")")
			return hostPart
		}
	}
	return "unknown"
}

func extractDB(dsn string) string {
	// Try to extract database name from DSN
	if idx := strings.LastIndex(dsn, "/"); idx >= 0 {
		dbPart := dsn[idx+1:]
		// Remove ?params
		if qIdx := strings.Index(dbPart, "?"); qIdx >= 0 {
			dbPart = dbPart[:qIdx]
		}
		if dbPart != "" {
			return dbPart
		}
	}
	return "unknown"
}

// databaseSourceIdentity hashes the logical source coordinates, principal, and
// non-secret DSN options. Password rotations do not change it, while role or
// search-path changes do because they can resolve "logs" to a different source.
func databaseSourceIdentity(driverName, dsn string) string {
	material := strings.ToLower(strings.TrimSpace(driverName)) + "\x00" + credentialFreeDatabaseSourceMaterial(dsn)
	return hashDatabaseSourceMaterial(material)
}

func hashDatabaseSourceMaterial(material string) string {
	sum := sha256.Sum256([]byte(material))
	return fmt.Sprintf("db:%x", sum[:16])
}

// ResolveLogSource fingerprints the effective principal and concrete `logs`
// relation selected by the current database session. PostgreSQL queries later
// use the returned schema-qualified relation, so a pool connection with a
// different search_path cannot silently read a different table after binding.
func (m *Manager) ResolveLogSource(ctx context.Context, baseIdentity string) (ResolvedLogSource, error) {
	if m == nil || m.DB == nil {
		return ResolvedLogSource{}, fmt.Errorf("log database is not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	driverName := strings.ToLower(strings.TrimSpace(m.DB.DriverName()))
	if strings.Contains(driverName, "sqlite") {
		return ResolvedLogSource{Identity: baseIdentity, QualifiedTable: "logs"}, nil
	}

	if m.IsPG || strings.Contains(driverName, "pgx") || strings.Contains(driverName, "postgres") {
		var databaseName, currentSchema, principal string
		var relationSchema, relationName, relationOID, relationKind string
		err := m.DB.QueryRowxContext(ctx, `SELECT
			COALESCE(current_database(), ''),
			COALESCE(current_schema(), ''),
			COALESCE(current_user, ''),
			COALESCE(namespace.nspname, ''),
			COALESCE(relation.relname, ''),
			COALESCE(relation.oid::text, ''),
			COALESCE(relation.relkind::text, '')
		FROM (SELECT to_regclass('logs') AS relation_id) AS resolved
		LEFT JOIN pg_class AS relation ON relation.oid = resolved.relation_id
		LEFT JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace`).
			Scan(&databaseName, &currentSchema, &principal, &relationSchema, &relationName, &relationOID, &relationKind)
		if err != nil {
			return ResolvedLogSource{}, fmt.Errorf("resolve PostgreSQL logs relation: %w", err)
		}
		if relationSchema == "" || relationName == "" || relationOID == "" {
			return ResolvedLogSource{}, fmt.Errorf("resolve PostgreSQL logs relation: logs is not visible in the effective search_path")
		}
		material := strings.Join([]string{
			baseIdentity, "postgresql", databaseName, currentSchema, principal,
			relationSchema, relationName, relationOID, relationKind,
		}, "\x00")
		return ResolvedLogSource{
			Identity:       hashDatabaseSourceMaterial(material),
			QualifiedTable: quotePostgresIdentifier(relationSchema) + "." + quotePostgresIdentifier(relationName),
		}, nil
	}

	if strings.Contains(driverName, "mysql") {
		var databaseName, principal string
		if err := m.DB.QueryRowxContext(ctx, `SELECT COALESCE(DATABASE(), ''), COALESCE(CURRENT_USER(), '')`).Scan(&databaseName, &principal); err != nil {
			return ResolvedLogSource{}, fmt.Errorf("resolve MySQL log source: %w", err)
		}
		if databaseName == "" {
			return ResolvedLogSource{}, fmt.Errorf("resolve MySQL log source: no current database")
		}
		var exists int
		if err := m.DB.QueryRowxContext(ctx, `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name='logs'`, databaseName).Scan(&exists); err != nil {
			return ResolvedLogSource{}, fmt.Errorf("resolve MySQL logs relation: %w", err)
		}
		if exists == 0 {
			return ResolvedLogSource{}, fmt.Errorf("resolve MySQL logs relation: logs does not exist in the current database")
		}
		material := strings.Join([]string{baseIdentity, "mysql", databaseName, principal, "logs"}, "\x00")
		return ResolvedLogSource{
			Identity:       hashDatabaseSourceMaterial(material),
			QualifiedTable: quoteMySQLIdentifier(databaseName) + "." + quoteMySQLIdentifier("logs"),
		}, nil
	}

	return ResolvedLogSource{Identity: baseIdentity, QualifiedTable: "logs"}, nil
}

func quotePostgresIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

func quoteMySQLIdentifier(value string) string {
	return "`" + strings.ReplaceAll(value, "`", "``") + "`"
}

func credentialFreeDatabaseSourceMaterial(dsn string) string {
	trimmed := strings.TrimSpace(dsn)
	if parsed, err := url.Parse(trimmed); err == nil && parsed.Scheme != "" && parsed.Host != "" {
		principal := ""
		if parsed.User != nil {
			principal = parsed.User.Username()
		}
		return strings.Join([]string{
			strings.ToLower(parsed.Scheme), principal, strings.ToLower(parsed.Host),
			strings.TrimPrefix(parsed.EscapedPath(), "/"), canonicalSafeDSNOptions(parsed.Query()),
		}, "\x00")
	}

	lowerDSN := strings.ToLower(trimmed)
	if strings.Contains(lowerDSN, "host=") || strings.Contains(lowerDSN, "dbname=") ||
		strings.Contains(lowerDSN, "database=") || strings.Contains(lowerDSN, "user=") || strings.Contains(lowerDSN, "password=") {
		values := parseKeywordDSN(trimmed)
		host := values["host"]
		if port := values["port"]; port != "" {
			host += ":" + port
		}
		databaseName := values["dbname"]
		if databaseName == "" {
			databaseName = values["database"]
		}
		options := url.Values{}
		for key, value := range values {
			switch key {
			case "host", "port", "user", "username", "dbname", "database", "password":
				continue
			}
			options.Add(key, value)
		}
		principal := values["user"]
		if principal == "" {
			principal = values["username"]
		}
		return strings.Join([]string{principal, strings.ToLower(host), databaseName, canonicalSafeDSNOptions(options)}, "\x00")
	}

	// MySQL's common user:password@tcp(host:port)/database form.
	principal := ""
	if at := strings.LastIndex(trimmed, "@"); at >= 0 {
		principal = trimmed[:at]
		if colon := strings.Index(principal, ":"); colon >= 0 {
			principal = principal[:colon]
		}
		trimmed = trimmed[at+1:]
	}
	if slash := strings.Index(trimmed, "/"); slash >= 0 {
		host := strings.TrimSuffix(strings.TrimPrefix(trimmed[:slash], "tcp("), ")")
		databaseName := trimmed[slash+1:]
		options := ""
		if query := strings.Index(databaseName, "?"); query >= 0 {
			if values, err := url.ParseQuery(databaseName[query+1:]); err == nil {
				options = canonicalSafeDSNOptions(values)
			}
			databaseName = databaseName[:query]
		}
		return strings.Join([]string{principal, strings.ToLower(host), databaseName, options}, "\x00")
	}

	return trimmed
}

func canonicalSafeDSNOptions(values url.Values) string {
	keys := make([]string, 0, len(values))
	for key := range values {
		if !isSecretDSNOption(key) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		items := append([]string(nil), values[key]...)
		sort.Strings(items)
		for _, value := range items {
			parts = append(parts, strings.ToLower(key)+"="+value)
		}
	}
	return strings.Join(parts, "&")
}

func isSecretDSNOption(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "password", "passwd", "pwd", "passfile", "sslpassword", "sslkey":
		return true
	default:
		return false
	}
}

func parseKeywordDSN(input string) map[string]string {
	values := map[string]string{}
	for i := 0; i < len(input); {
		for i < len(input) && (input[i] == ' ' || input[i] == '\t' || input[i] == '\r' || input[i] == '\n') {
			i++
		}
		start := i
		for i < len(input) && input[i] != '=' && input[i] != ' ' && input[i] != '\t' {
			i++
		}
		if i >= len(input) || input[i] != '=' {
			for i < len(input) && input[i] != ' ' && input[i] != '\t' {
				i++
			}
			continue
		}
		key := strings.ToLower(strings.TrimSpace(input[start:i]))
		i++
		var value strings.Builder
		quote := byte(0)
		if i < len(input) && (input[i] == '\'' || input[i] == '"') {
			quote = input[i]
			i++
		}
		for i < len(input) {
			if input[i] == '\\' && i+1 < len(input) {
				i++
				value.WriteByte(input[i])
				i++
				continue
			}
			if quote != 0 && input[i] == quote {
				i++
				break
			}
			if quote == 0 && (input[i] == ' ' || input[i] == '\t' || input[i] == '\r' || input[i] == '\n') {
				break
			}
			value.WriteByte(input[i])
			i++
		}
		if key != "" {
			values[key] = value.String()
		}
	}
	return values
}
