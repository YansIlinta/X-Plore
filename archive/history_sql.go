package archive

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/YansIlinta/X-Plore/api"
)

//go:embed schema/mysql.sql
var mysqlHistorySchema string

//go:embed schema/postgres.sql
var postgresHistorySchema string

const maxSQLIdentifier = 255
const maxSQLToken = 1024

type SQLHistoryStore struct {
	db      *sql.DB
	dialect string
	schema  string
}

func NewSQLHistoryStore(db *sql.DB, dialect string) (*SQLHistoryStore, error) {
	if db == nil {
		return nil, failure(api.CodeInvalidConfig, "history database is required")
	}
	var schema string
	switch dialect {
	case "mysql":
		schema = mysqlHistorySchema
	case "postgres":
		schema = postgresHistorySchema
	default:
		return nil, failure(api.CodeUnsupported, "unsupported history dialect")
	}
	return &SQLHistoryStore{db: db, dialect: dialect, schema: schema}, nil
}

func (s *SQLHistoryStore) EnsureSchema(ctx context.Context) error {
	for _, statement := range strings.Split(s.schema, ";") {
		if strings.TrimSpace(statement) == "" {
			continue
		}
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func (s *SQLHistoryStore) bind(query string) string {
	if s.dialect == "mysql" {
		return query
	}
	var b strings.Builder
	n := 1
	for _, r := range query {
		if r == '?' {
			fmt.Fprintf(&b, "$%d", n)
			n++
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func decimal(v uint64) string { return strconv.FormatUint(v, 10) }

func scanUint(value any) (uint64, error) {
	var text string
	switch v := value.(type) {
	case int64:
		if v < 0 {
			return 0, fmt.Errorf("negative unsigned value %d", v)
		}
		return uint64(v), nil
	case []byte:
		text = string(v)
	case string:
		text = v
	default:
		return 0, fmt.Errorf("unsupported unsigned SQL value %T", value)
	}
	return strconv.ParseUint(text, 10, 64)
}

func checkText(name, value string, limit int) error {
	if value == "" || len(value) > limit {
		return failure(api.CodeConflict, name+" is empty or too long")
	}
	return nil
}

func checkSource(a Assignment) error {
	for name, value := range map[string]string{"consumer": a.Consumer, "engine": a.Source.Engine, "stream": a.Source.Stream, "shard": a.Source.Shard} {
		if err := checkText(name, value, maxSQLIdentifier); err != nil {
			return err
		}
	}
	return nil
}

func checkCanonical(e api.Event) error {
	if e.Seq == 0 || e.PrevSeq >= e.Seq || e.Room != e.Key.Room {
		return failure(api.CodeConflict, "invalid canonical chain")
	}
	fields := map[string]string{"room": e.Room, "group_id": e.GroupID, "uid": e.Key.UID, "scope": e.Key.Scope, "client_msg_id": e.Key.ClientMsgID, "original_hash": e.OriginalHash, "payload_hash": e.PayloadHash}
	for name, value := range fields {
		if err := checkText(name, value, maxSQLIdentifier); err != nil {
			return err
		}
	}
	return nil
}

func (s *SQLHistoryStore) Checkpoint(ctx context.Context, a Assignment) (Checkpoint, error) {
	if err := checkSource(a); err != nil {
		return Checkpoint{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Checkpoint{}, err
	}
	defer tx.Rollback()
	if s.dialect == "mysql" {
		_, err = tx.ExecContext(ctx, "INSERT IGNORE INTO archive_checkpoints (consumer,engine,stream,shard,token,generation) VALUES (?,?,?,?,?,?)", []byte(a.Consumer), []byte(a.Source.Engine), []byte(a.Source.Stream), []byte(a.Source.Shard), []byte(""), decimal(a.Generation))
		if err != nil {
			return Checkpoint{}, err
		}
	} else {
		_, err = tx.ExecContext(ctx, "INSERT INTO archive_checkpoints (consumer,engine,stream,shard,token,generation) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (consumer,engine,stream,shard) DO NOTHING", []byte(a.Consumer), []byte(a.Source.Engine), []byte(a.Source.Stream), []byte(a.Source.Shard), []byte(""), decimal(a.Generation))
		if err != nil {
			return Checkpoint{}, err
		}
	}
	var token []byte
	var generation any
	err = tx.QueryRowContext(ctx, s.bind("SELECT token,generation FROM archive_checkpoints WHERE consumer=? AND engine=? AND stream=? AND shard=? FOR UPDATE"), []byte(a.Consumer), []byte(a.Source.Engine), []byte(a.Source.Stream), []byte(a.Source.Shard)).Scan(&token, &generation)
	if err != nil {
		return Checkpoint{}, err
	}
	current, err := scanUint(generation)
	if err != nil {
		return Checkpoint{}, err
	}
	if a.Generation < current {
		return Checkpoint{}, failure(api.CodeConflict, "stale consumer generation")
	}
	if _, err = tx.ExecContext(ctx, s.bind("UPDATE archive_checkpoints SET generation=? WHERE consumer=? AND engine=? AND stream=? AND shard=?"), decimal(a.Generation), []byte(a.Consumer), []byte(a.Source.Engine), []byte(a.Source.Stream), []byte(a.Source.Shard)); err != nil {
		return Checkpoint{}, err
	}
	if err = tx.Commit(); err != nil {
		return Checkpoint{}, err
	}
	return Checkpoint{Position: Position(a.Source, string(token)), Generation: a.Generation}, nil
}

const eventColumns = "room,seq,prev_seq,group_id,accepted_index,owner_epoch,accept_view_epoch,key_uid,key_scope,key_client_msg_id,original_hash,payload_hash,body,accepted_at"

func scanEvent(row interface{ Scan(...any) error }) (api.Event, error) {
	var e api.Event
	var room, group, uid, scope, client, original, payload []byte
	var seq, prev, accepted, owner, view any
	err := row.Scan(&room, &seq, &prev, &group, &accepted, &owner, &view, &uid, &scope, &client, &original, &payload, &e.Body, &e.AcceptedAt)
	if err != nil {
		return e, err
	}
	if e.Seq, err = scanUint(seq); err != nil {
		return e, err
	}
	if e.PrevSeq, err = scanUint(prev); err != nil {
		return e, err
	}
	if e.AcceptedIndex, err = scanUint(accepted); err != nil {
		return e, err
	}
	if e.OwnerEpoch, err = scanUint(owner); err != nil {
		return e, err
	}
	if e.AcceptViewEpoch, err = scanUint(view); err != nil {
		return e, err
	}
	e.Room, e.GroupID = string(room), string(group)
	e.Key = api.BusinessKey{Room: e.Room, UID: string(uid), Scope: string(scope), ClientMsgID: string(client)}
	e.OriginalHash, e.PayloadHash = string(original), string(payload)
	return e, nil
}

func (s *SQLHistoryStore) findEvent(ctx context.Context, tx *sql.Tx, where string, lock bool, args ...any) (api.Event, bool, error) {
	query := "SELECT " + eventColumns + " FROM archive_events WHERE " + where
	if lock {
		query += " FOR UPDATE"
	}
	e, err := scanEvent(tx.QueryRowContext(ctx, s.bind(query), args...))
	if errors.Is(err, sql.ErrNoRows) {
		return api.Event{}, false, nil
	}
	return e, err == nil, err
}

func verifyCollision(found api.Event, ok bool, want api.Event) error {
	if ok && !sameEvent(found, want) {
		return failure(api.CodeConflict, "canonical event differs")
	}
	return nil
}

func (s *SQLHistoryStore) ApplyBatch(ctx context.Context, b ArchiveBatch) error {
	if err := checkSource(b.Assignment); err != nil {
		return err
	}
	if b.From.Source() != b.Assignment.Source || b.Through.Source() != b.Assignment.Source || len(b.From.Token) > maxSQLToken || len(b.Through.Token) > maxSQLToken {
		return failure(api.CodeConflict, "checkpoint/source mismatch")
	}
	rooms := map[string]struct{}{}
	for _, e := range b.Events {
		if err := checkCanonical(e); err != nil {
			return err
		}
		rooms[e.Room] = struct{}{}
	}
	ordered := make([]string, 0, len(rooms))
	for room := range rooms {
		ordered = append(ordered, room)
	}
	sort.Strings(ordered)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, room := range ordered {
		if s.dialect == "mysql" {
			_, err = tx.ExecContext(ctx, "INSERT IGNORE INTO archive_visible (room,seq) VALUES (?,?)", []byte(room), "0")
		} else {
			_, err = tx.ExecContext(ctx, "INSERT INTO archive_visible (room,seq) VALUES ($1,$2) ON CONFLICT (room) DO NOTHING", []byte(room), "0")
		}
		if err != nil {
			return err
		}
		var locked any
		if err = tx.QueryRowContext(ctx, s.bind("SELECT seq FROM archive_visible WHERE room=? FOR UPDATE"), []byte(room)).Scan(&locked); err != nil {
			return err
		}
	}
	var token []byte
	var generation any
	err = tx.QueryRowContext(ctx, s.bind("SELECT token,generation FROM archive_checkpoints WHERE consumer=? AND engine=? AND stream=? AND shard=? FOR UPDATE"), []byte(b.Assignment.Consumer), []byte(b.Assignment.Source.Engine), []byte(b.Assignment.Source.Stream), []byte(b.Assignment.Source.Shard)).Scan(&token, &generation)
	if err != nil {
		return err
	}
	current, err := scanUint(generation)
	if err != nil {
		return err
	}
	if current != b.Assignment.Generation || string(token) != b.From.Token {
		return failure(api.CodeConflict, "consumer generation or checkpoint changed")
	}
	for _, e := range b.Events {
		checks := []struct {
			where string
			args  []any
		}{
			{"room=? AND seq=?", []any{[]byte(e.Room), decimal(e.Seq)}},
			{"room=? AND key_uid=? AND key_scope=? AND key_client_msg_id=?", []any{[]byte(e.Room), []byte(e.Key.UID), []byte(e.Key.Scope), []byte(e.Key.ClientMsgID)}},
			{"room=? AND prev_seq=?", []any{[]byte(e.Room), decimal(e.PrevSeq)}},
		}
		exists := false
		for _, check := range checks {
			found, ok, findErr := s.findEvent(ctx, tx, check.where, true, check.args...)
			if findErr != nil {
				return findErr
			}
			if err = verifyCollision(found, ok, e); err != nil {
				return err
			}
			exists = exists || ok
		}
		if exists {
			continue
		}
		_, err = tx.ExecContext(ctx, s.bind("INSERT INTO archive_events ("+eventColumns+") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)"), []byte(e.Room), decimal(e.Seq), decimal(e.PrevSeq), []byte(e.GroupID), decimal(e.AcceptedIndex), decimal(e.OwnerEpoch), decimal(e.AcceptViewEpoch), []byte(e.Key.UID), []byte(e.Key.Scope), []byte(e.Key.ClientMsgID), []byte(e.OriginalHash), []byte(e.PayloadHash), e.Body, e.AcceptedAt)
		if err != nil {
			return err
		}
	}
	for _, room := range ordered {
		var raw any
		if err = tx.QueryRowContext(ctx, s.bind("SELECT seq FROM archive_visible WHERE room=?"), []byte(room)).Scan(&raw); err != nil {
			return err
		}
		visible, err := scanUint(raw)
		if err != nil {
			return err
		}
		for {
			next, ok, findErr := s.findEvent(ctx, tx, "room=? AND prev_seq=?", true, []byte(room), decimal(visible))
			if findErr != nil {
				return findErr
			}
			if !ok {
				break
			}
			visible = next.Seq
			if _, err = tx.ExecContext(ctx, s.bind("UPDATE archive_events SET chain_visible=TRUE WHERE room=? AND seq=?"), []byte(room), decimal(visible)); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, s.bind("UPDATE archive_visible SET seq=? WHERE room=?"), decimal(visible), []byte(room)); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, s.bind("UPDATE archive_checkpoints SET token=? WHERE consumer=? AND engine=? AND stream=? AND shard=?"), []byte(b.Through.Token), []byte(b.Assignment.Consumer), []byte(b.Assignment.Source.Engine), []byte(b.Assignment.Source.Stream), []byte(b.Assignment.Source.Shard))
	if err != nil {
		return err
	}
	return tx.Commit()
}

// VerifyEvents 在确认broker前缀前核验已提交事件；乱序事件虽未接上
// 可见链也能持久化，因此这里不要求chain_visible。
func (s *SQLHistoryStore) VerifyEvents(ctx context.Context, a Assignment, position SourcePosition, events []api.Event) error {
	if err := checkSource(a); err != nil {
		return err
	}
	if position.Source() != a.Source || len(position.Token) > maxSQLToken || len(events) > 500 {
		return failure(api.CodeConflict, "verification source, token, or batch mismatch")
	}
	for _, event := range events {
		if err := checkCanonical(event); err != nil {
			return err
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var token []byte
	var generation any
	err = tx.QueryRowContext(ctx, s.bind("SELECT token,generation FROM archive_checkpoints WHERE consumer=? AND engine=? AND stream=? AND shard=? FOR UPDATE"), []byte(a.Consumer), []byte(a.Source.Engine), []byte(a.Source.Stream), []byte(a.Source.Shard)).Scan(&token, &generation)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return failure(api.CodeConflict, "verification checkpoint missing")
		}
		return err
	}
	current, err := scanUint(generation)
	if err != nil {
		return err
	}
	if current != a.Generation || string(token) != position.Token {
		return failure(api.CodeConflict, "verification checkpoint changed")
	}
	for _, want := range events {
		found, ok, findErr := s.findEvent(ctx, tx, "room=? AND seq=?", false, []byte(want.Room), decimal(want.Seq))
		if findErr != nil {
			return findErr
		}
		if !ok || !sameEvent(found, want) {
			return failure(api.CodeConflict, "committed canonical event missing or different")
		}
	}
	return tx.Commit()
}

func (s *SQLHistoryStore) ReadPrefix(ctx context.Context, r PrefixRequest) (Prefix, error) {
	out := Prefix{NextCursor: r.AfterSeq}
	if r.AfterSeq > r.UntilSeq || r.MaxBytes <= 0 {
		return out, failure(api.CodeInvalidConfig, "invalid prefix range or byte limit")
	}
	if err := checkText("room", r.Room, maxSQLIdentifier); err != nil {
		return out, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var raw any
	err = tx.QueryRowContext(ctx, s.bind("SELECT seq FROM archive_visible WHERE room=?"), []byte(r.Room)).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		raw = "0"
	} else if err != nil {
		return out, err
	}
	if out.Visible, err = scanUint(raw); err != nil {
		return out, err
	}
	if r.AfterSeq != 0 {
		_, ok, findErr := s.findEvent(ctx, tx, "room=? AND seq=? AND chain_visible=TRUE", false, []byte(r.Room), decimal(r.AfterSeq))
		if findErr != nil {
			return out, findErr
		}
		if !ok || r.AfterSeq > out.Visible {
			return out, failure(api.CodeNeedReplay, "cursor is not a visible boundary")
		}
	}
	used := 0
	for out.NextCursor < r.UntilSeq {
		e, ok, findErr := s.findEvent(ctx, tx, "room=? AND prev_seq=?", false, []byte(r.Room), decimal(out.NextCursor))
		if findErr != nil {
			return out, findErr
		}
		if !ok || e.Seq > out.Visible || e.Seq > r.UntilSeq {
			break
		}
		wire, marshalErr := json.Marshal(e)
		if marshalErr != nil {
			return out, marshalErr
		}
		if used+len(wire) > r.MaxBytes {
			if len(out.Events) == 0 {
				return out, failure(api.CodeBusy, "first event exceeds byte limit")
			}
			break
		}
		out.Events = append(out.Events, e)
		out.NextCursor = e.Seq
		used += len(wire)
	}
	out.Complete = out.NextCursor == r.UntilSeq
	if err = tx.Commit(); err != nil {
		return Prefix{}, err
	}
	return out, nil
}

var _ HistoryStore = (*SQLHistoryStore)(nil)
