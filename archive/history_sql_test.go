package archive

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"math"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"

	"github.com/YansIlinta/X-Plore/api"
)

func TestSQLCheckpointRaisesGenerationAndReturnsPosition(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := NewSQLHistoryStore(db, "mysql")
	if err != nil {
		t.Fatal(err)
	}
	a := Assignment{Consumer: "worker", Source: Source{Engine: "kafka", Stream: "events", Shard: "3"}, Generation: math.MaxUint64}
	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("INSERT IGNORE INTO archive_checkpoints (consumer,engine,stream,shard,token,generation) VALUES (?,?,?,?,?,?)")).
		WithArgs([]byte("worker"), []byte("kafka"), []byte("events"), []byte("3"), []byte(""), "18446744073709551615").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT token,generation FROM archive_checkpoints WHERE consumer=? AND engine=? AND stream=? AND shard=? FOR UPDATE")).
		WithArgs([]byte("worker"), []byte("kafka"), []byte("events"), []byte("3")).
		WillReturnRows(sqlmock.NewRows([]string{"token", "generation"}).AddRow([]byte("offset-9"), []byte("18446744073709551615")))
	mock.ExpectExec(regexp.QuoteMeta("UPDATE archive_checkpoints SET generation=? WHERE consumer=? AND engine=? AND stream=? AND shard=?")).
		WithArgs("18446744073709551615", []byte("worker"), []byte("kafka"), []byte("events"), []byte("3")).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	cp, err := store.Checkpoint(context.Background(), a)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Generation != math.MaxUint64 || cp.Position.Token != "offset-9" {
		t.Fatalf("unexpected checkpoint: %#v", cp)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func sqlTestEvent(seq, prev uint64) api.Event {
	return api.Event{Room: "room", Seq: seq, PrevSeq: prev, GroupID: "group", AcceptedIndex: seq + 100, OwnerEpoch: 3, AcceptViewEpoch: 4, Key: api.BusinessKey{Room: "room", UID: "uid", Scope: "scope", ClientMsgID: decimal(seq)}, OriginalHash: "original", PayloadHash: "payload", Body: []byte("body"), AcceptedAt: 1234}
}

func eventRow(e api.Event) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"room", "seq", "prev_seq", "group_id", "accepted_index", "owner_epoch", "accept_view_epoch", "key_uid", "key_scope", "key_client_msg_id", "original_hash", "payload_hash", "body", "accepted_at"}).
		AddRow([]byte(e.Room), []byte(decimal(e.Seq)), []byte(decimal(e.PrevSeq)), []byte(e.GroupID), []byte(decimal(e.AcceptedIndex)), []byte(decimal(e.OwnerEpoch)), []byte(decimal(e.AcceptViewEpoch)), []byte(e.Key.UID), []byte(e.Key.Scope), []byte(e.Key.ClientMsgID), []byte(e.OriginalHash), []byte(e.PayloadHash), e.Body, e.AcceptedAt)
}

func emptyEventRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"room", "seq", "prev_seq", "group_id", "accepted_index", "owner_epoch", "accept_view_epoch", "key_uid", "key_scope", "key_client_msg_id", "original_hash", "payload_hash", "body", "accepted_at"})
}

func expectEventQuery(mock sqlmock.Sqlmock, where string, args []any, rows *sqlmock.Rows) {
	values := make([]driver.Value, len(args))
	for i := range args {
		values[i] = args[i]
	}
	mock.ExpectQuery(regexp.QuoteMeta("SELECT " + eventColumns + " FROM archive_events WHERE " + where + " FOR UPDATE")).WithArgs(values...).WillReturnRows(rows)
}

func expectApplyPrefix(mock sqlmock.Sqlmock, generation string) {
	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta("INSERT IGNORE INTO archive_visible (room,seq) VALUES (?,?)")).WithArgs([]byte("room"), "0").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT seq FROM archive_visible WHERE room=? FOR UPDATE")).WithArgs([]byte("room")).WillReturnRows(sqlmock.NewRows([]string{"seq"}).AddRow([]byte("0")))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT token,generation FROM archive_checkpoints WHERE consumer=? AND engine=? AND stream=? AND shard=? FOR UPDATE")).WithArgs([]byte("worker"), []byte("kafka"), []byte("events"), []byte("0")).WillReturnRows(sqlmock.NewRows([]string{"token", "generation"}).AddRow([]byte("from"), []byte(generation)))
}

func TestSQLApplyBatchOutOfOrderGapBecomesVisibleAtomically(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, _ := NewSQLHistoryStore(db, "mysql")
	a := Assignment{Consumer: "worker", Source: Source{Engine: "kafka", Stream: "events", Shard: "0"}, Generation: 7}
	e10, e5 := sqlTestEvent(10, 5), sqlTestEvent(5, 0)
	e10.Body = nil
	expectApplyPrefix(mock, "7")
	for index, e := range []api.Event{e10, e5} {
		expectEventQuery(mock, "room=? AND seq=?", []any{[]byte("room"), decimal(e.Seq)}, emptyEventRows())
		expectEventQuery(mock, "room=? AND key_uid=? AND key_scope=? AND key_client_msg_id=?", []any{[]byte("room"), []byte("uid"), []byte("scope"), []byte(decimal(e.Seq))}, emptyEventRows())
		expectEventQuery(mock, "room=? AND prev_seq=?", []any{[]byte("room"), decimal(e.PrevSeq)}, emptyEventRows())
		insert := mock.ExpectExec(regexp.QuoteMeta("INSERT INTO archive_events (" + eventColumns + ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)"))
		if index == 0 {
			insert.WithArgs([]byte("room"), "10", "5", []byte("group"), "110", "3", "4", []byte("uid"), []byte("scope"), []byte("10"), []byte("original"), []byte("payload"), []byte(nil), int64(1234))
		}
		insert.WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectQuery(regexp.QuoteMeta("SELECT seq FROM archive_visible WHERE room=?")).WithArgs([]byte("room")).WillReturnRows(sqlmock.NewRows([]string{"seq"}).AddRow([]byte("0")))
	expectEventQuery(mock, "room=? AND prev_seq=?", []any{[]byte("room"), "0"}, eventRow(e5))
	mock.ExpectExec(regexp.QuoteMeta("UPDATE archive_events SET chain_visible=TRUE WHERE room=? AND seq=?")).WithArgs([]byte("room"), "5").WillReturnResult(sqlmock.NewResult(0, 1))
	expectEventQuery(mock, "room=? AND prev_seq=?", []any{[]byte("room"), "5"}, eventRow(e10))
	mock.ExpectExec(regexp.QuoteMeta("UPDATE archive_events SET chain_visible=TRUE WHERE room=? AND seq=?")).WithArgs([]byte("room"), "10").WillReturnResult(sqlmock.NewResult(0, 1))
	expectEventQuery(mock, "room=? AND prev_seq=?", []any{[]byte("room"), "10"}, emptyEventRows())
	mock.ExpectExec(regexp.QuoteMeta("UPDATE archive_visible SET seq=? WHERE room=?")).WithArgs("10", []byte("room")).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("UPDATE archive_checkpoints SET token=? WHERE consumer=? AND engine=? AND stream=? AND shard=?")).WithArgs([]byte("through"), []byte("worker"), []byte("kafka"), []byte("events"), []byte("0")).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
	err = store.ApplyBatch(context.Background(), ArchiveBatch{Assignment: a, From: Position(a.Source, "from"), Through: Position(a.Source, "through"), Events: []api.Event{e10, e5}})
	if err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSQLApplyBatchRejectsStaleGeneration(t *testing.T) {
	db, mock, _ := sqlmock.New()
	defer db.Close()
	store, _ := NewSQLHistoryStore(db, "mysql")
	a := Assignment{Consumer: "worker", Source: Source{Engine: "kafka", Stream: "events", Shard: "0"}, Generation: 6}
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT token,generation FROM archive_checkpoints WHERE consumer=? AND engine=? AND stream=? AND shard=? FOR UPDATE")).WillReturnRows(sqlmock.NewRows([]string{"token", "generation"}).AddRow([]byte("from"), []byte("7")))
	mock.ExpectRollback()
	err := store.ApplyBatch(context.Background(), ArchiveBatch{Assignment: a, From: Position(a.Source, "from"), Through: Position(a.Source, "through")})
	if err == nil {
		t.Fatal("expected stale generation conflict")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSQLApplyBatchVerifiesEveryUniqueCollision(t *testing.T) {
	checks := []struct {
		name, where string
		args        func(api.Event) []any
	}{
		{"room-seq", "room=? AND seq=?", func(e api.Event) []any { return []any{[]byte(e.Room), decimal(e.Seq)} }},
		{"business", "room=? AND key_uid=? AND key_scope=? AND key_client_msg_id=?", func(e api.Event) []any {
			return []any{[]byte(e.Room), []byte(e.Key.UID), []byte(e.Key.Scope), []byte(e.Key.ClientMsgID)}
		}},
		{"predecessor", "room=? AND prev_seq=?", func(e api.Event) []any { return []any{[]byte(e.Room), decimal(e.PrevSeq)} }},
	}
	for index, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			db, mock, _ := sqlmock.New()
			defer db.Close()
			store, _ := NewSQLHistoryStore(db, "mysql")
			a := Assignment{Consumer: "worker", Source: Source{Engine: "kafka", Stream: "events", Shard: "0"}, Generation: 7}
			e := sqlTestEvent(5, 0)
			other := e
			other.Body = []byte("different")
			expectApplyPrefix(mock, "7")
			for i, candidate := range checks {
				rows := emptyEventRows()
				if i == index {
					rows = eventRow(other)
				}
				expectEventQuery(mock, candidate.where, candidate.args(e), rows)
				if i == index {
					break
				}
			}
			mock.ExpectRollback()
			err := store.ApplyBatch(context.Background(), ArchiveBatch{Assignment: a, From: Position(a.Source, "from"), Through: Position(a.Source, "through"), Events: []api.Event{e}})
			if err == nil {
				t.Fatal("expected canonical collision")
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSQLVerifyEventsAcceptsDurableInvisibleEvent(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, _ := NewSQLHistoryStore(db, "mysql")
	a := Assignment{Consumer: "worker", Source: Source{Engine: "kafka", Stream: "events", Shard: "0"}, Generation: 7}
	event := sqlTestEvent(10, 5)
	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT token,generation FROM archive_checkpoints WHERE consumer=? AND engine=? AND stream=? AND shard=? FOR UPDATE")).
		WithArgs([]byte("worker"), []byte("kafka"), []byte("events"), []byte("0")).
		WillReturnRows(sqlmock.NewRows([]string{"token", "generation"}).AddRow([]byte("through"), []byte("7")))
	mock.ExpectQuery(regexp.QuoteMeta("SELECT "+eventColumns+" FROM archive_events WHERE room=? AND seq=?")).
		WithArgs([]byte("room"), "10").
		WillReturnRows(eventRow(event))
	mock.ExpectCommit()
	if err = store.VerifyEvents(context.Background(), a, Position(a.Source, "through"), []api.Event{event}); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSQLExternalRoundTrip(t *testing.T) {
	tests := []struct{ name, driver, dialect, env string }{{"mysql", "mysql", "mysql", "XPLORE_MYSQL_DSN"}, {"postgres", "postgres", "postgres", "XPLORE_POSTGRES_DSN"}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skip(tc.env + " is not set")
			}
			db, err := sql.Open(tc.driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			store, err := NewSQLHistoryStore(db, tc.dialect)
			if err != nil {
				t.Fatal(err)
			}
			if err = store.EnsureSchema(ctx); err != nil {
				t.Fatal(err)
			}
			room := "external-" + tc.name + "-" + decimal(uint64(time.Now().UnixNano()))
			source := Source{Engine: "external", Stream: room, Shard: "0"}
			a := Assignment{Consumer: room, Source: source, Generation: 1}
			if _, err = store.Checkpoint(ctx, a); err != nil {
				t.Fatal(err)
			}
			e := sqlTestEvent(9, 0)
			e.Room, e.Key.Room = room, room
			e.Body = nil
			if err = store.ApplyBatch(ctx, ArchiveBatch{Assignment: a, From: Position(source, ""), Through: Position(source, "1"), Events: []api.Event{e}}); err != nil {
				t.Fatal(err)
			}
			prefix, err := store.ReadPrefix(ctx, PrefixRequest{Room: room, UntilSeq: 9, MaxBytes: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			if !prefix.Complete || len(prefix.Events) != 1 || !sameEvent(prefix.Events[0], e) {
				t.Fatalf("unexpected prefix: %#v", prefix)
			}
		})
	}
}

func TestSQLReadPrefixRejectsInvisibleCursorAndOversizedFirstEvent(t *testing.T) {
	for _, tc := range []struct {
		name    string
		after   uint64
		prepare func(sqlmock.Sqlmock)
	}{
		{"invisible-cursor", 5, func(mock sqlmock.Sqlmock) {
			mock.ExpectQuery(regexp.QuoteMeta("SELECT "+eventColumns+" FROM archive_events WHERE room=? AND seq=? AND chain_visible=TRUE")).WithArgs([]byte("room"), "5").WillReturnRows(emptyEventRows())
		}},
		{"first-event-too-large", 0, func(mock sqlmock.Sqlmock) {
			mock.ExpectQuery(regexp.QuoteMeta("SELECT "+eventColumns+" FROM archive_events WHERE room=? AND prev_seq=?")).WithArgs([]byte("room"), "0").WillReturnRows(eventRow(sqlTestEvent(5, 0)))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, _ := sqlmock.New()
			defer db.Close()
			store, _ := NewSQLHistoryStore(db, "mysql")
			mock.ExpectBegin()
			mock.ExpectQuery(regexp.QuoteMeta("SELECT seq FROM archive_visible WHERE room=?")).WithArgs([]byte("room")).WillReturnRows(sqlmock.NewRows([]string{"seq"}).AddRow([]byte("5")))
			tc.prepare(mock)
			mock.ExpectRollback()
			_, err := store.ReadPrefix(context.Background(), PrefixRequest{Room: "room", AfterSeq: tc.after, UntilSeq: 5, MaxBytes: 1})
			if err == nil {
				t.Fatal("expected read rejection")
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSQLHelpersPreserveUint64AndPostgresPlaceholders(t *testing.T) {
	got, err := scanUint([]byte("18446744073709551615"))
	if err != nil || got != math.MaxUint64 {
		t.Fatalf("scanUint = %d, %v", got, err)
	}
	store := SQLHistoryStore{dialect: "postgres"}
	if got := store.bind("a=? AND b=?"); got != "a=$1 AND b=$2" {
		t.Fatalf("bind = %q", got)
	}
}
