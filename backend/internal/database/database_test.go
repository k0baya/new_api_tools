package database

import (
	"strings"
	"testing"
)

func TestDatabaseSourceIdentityExcludesPasswordsAndTracksLogicalPGSource(t *testing.T) {
	first := databaseSourceIdentity("pgx", "postgres://alice:secret-one@db.example:5432/newapi?sslmode=require&search_path=public")
	rotatedPassword := databaseSourceIdentity("pgx", "postgres://alice:secret-two@db.example:5432/newapi?sslmode=require&search_path=public")
	otherPrincipal := databaseSourceIdentity("pgx", "postgres://bob:secret-one@db.example:5432/newapi?sslmode=require&search_path=public")
	otherSearchPath := databaseSourceIdentity("pgx", "postgres://alice:secret-one@db.example:5432/newapi?sslmode=require&search_path=tenant_a")
	otherOptions := databaseSourceIdentity("pgx", "postgres://alice:secret-one@db.example:5432/newapi?sslmode=require&search_path=public&options=-c%20statement_timeout=5s")
	otherDatabase := databaseSourceIdentity("pgx", "postgres://alice:secret-one@db.example:5432/newapi_logs")
	if first != rotatedPassword {
		t.Fatalf("password rotation altered source identity: %q != %q", first, rotatedPassword)
	}
	for name, identity := range map[string]string{
		"principal": otherPrincipal, "search_path": otherSearchPath, "options": otherOptions, "database": otherDatabase,
	} {
		if first == identity {
			t.Fatalf("different %s produced the same source identity: %q", name, first)
		}
	}
	keywordFirst := databaseSourceIdentity("pgx", "host=/var/run/postgresql port=5432 dbname=newapi user=alice password=secret-one options='-c search_path=public'")
	keywordRotated := databaseSourceIdentity("pgx", "host=/var/run/postgresql port=5432 dbname=newapi user=alice password=secret-two options='-c search_path=public'")
	keywordPrincipal := databaseSourceIdentity("pgx", "host=/var/run/postgresql port=5432 dbname=newapi user=bob password=secret-one options='-c search_path=public'")
	keywordSearchPath := databaseSourceIdentity("pgx", "host=/var/run/postgresql port=5432 dbname=newapi user=alice password=secret-one options='-c search_path=tenant_a'")
	if keywordFirst != keywordRotated {
		t.Fatalf("keyword DSN password altered source identity: %q != %q", keywordFirst, keywordRotated)
	}
	if keywordFirst == keywordPrincipal || keywordFirst == keywordSearchPath {
		t.Fatalf("keyword DSN principal/search_path change was not detected")
	}
	for _, secret := range []string{"alice", "secret-one", "db.example", "newapi"} {
		if strings.Contains(first, secret) {
			t.Fatalf("source identity leaked %q: %q", secret, first)
		}
	}
}

func TestSetLogForTestingInjectsMetadata(t *testing.T) {
	want := LogSourceMetadata{Identity: "test-source", Configured: true, Fallback: true}
	SetLogForTesting(nil, want)
	if got := GetLogSourceMetadata(); got != want {
		t.Fatalf("metadata=%+v, want %+v", got, want)
	}
}

func TestResolvedLogSourceIdentityAndQuotedRelationChangeWithPhysicalTable(t *testing.T) {
	base := databaseSourceIdentity("pgx", "postgres://alice:secret@db.example/newapi")
	publicLogs := hashDatabaseSourceMaterial(strings.Join([]string{base, "postgresql", "newapi", "public", "alice", "public", "logs", "100", "r"}, "\x00"))
	tenantLogs := hashDatabaseSourceMaterial(strings.Join([]string{base, "postgresql", "newapi", "public", "alice", "tenant", "logs", "200", "r"}, "\x00"))
	if publicLogs == tenantLogs {
		t.Fatal("different resolved logs relations produced the same identity")
	}
	if got := quotePostgresIdentifier(`tenant"name`) + "." + quotePostgresIdentifier("logs"); got != `"tenant""name"."logs"` {
		t.Fatalf("quoted PostgreSQL relation=%q", got)
	}
	if got := quoteMySQLIdentifier("tenant`name") + "." + quoteMySQLIdentifier("logs"); got != "`tenant``name`.`logs`" {
		t.Fatalf("quoted MySQL relation=%q", got)
	}
}

func TestClickHouseDialectHelpers(t *testing.T) {
	m := &Manager{IsCH: true}

	if got, want := m.QuoteIdentifier("group"), "`group`"; got != want {
		t.Fatalf("QuoteIdentifier() = %q, want %q", got, want)
	}
	if got, want := m.StringAggDistinct("l.ip"), "arrayStringConcat(arraySort(groupUniqArray(l.ip)), ',')"; got != want {
		t.Fatalf("StringAggDistinct() = %q, want %q", got, want)
	}
	if got, want := m.CountDistinctNonEmpty("l.ip"), "uniqExactIf(l.ip, length(l.ip) > 0)"; got != want {
		t.Fatalf("CountDistinctNonEmpty() = %q, want %q", got, want)
	}
}
