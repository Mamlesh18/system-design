package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const (
	holdTTL        = 10 * time.Minute
	passTTL        = 10 * time.Minute // time an admitted user gets to hold seats
	maxSeats       = 10
	admitPerSecond = 200 // 100k people in the queue -> last one waits ~8 mins
)

// all or nothing: if any seat is already held, hold none of them
var holdScript = redis.NewScript(`
for _, k in ipairs(KEYS) do
  if redis.call('exists', k) == 1 then return 0 end
end
for _, k in ipairs(KEYS) do
  redis.call('set', k, ARGV[1], 'EX', ARGV[2])
end
return 1`)

// only delete holds that belong to this booking
var releaseScript = redis.NewScript(`
for _, k in ipairs(KEYS) do
  if redis.call('get', k) == ARGV[1] then redis.call('del', k) end
end
return 1`)

type server struct {
	db  *pgxpool.Pool
	rdb *redis.Client
}

func main() {
	ctx := context.Background()
	db, err := pgxpool.New(ctx, env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/tickets"))
	if err != nil {
		log.Fatal(err)
	}
	opt, err := redis.ParseURL(env("REDIS_URL", "redis://localhost:6379"))
	if err != nil {
		log.Fatal(err)
	}
	s := &server{db: db, rdb: redis.NewClient(opt)}
	go s.admitter()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/queue/{event}", s.joinQueue)
	mux.HandleFunc("GET /v1/queue/{event}", s.queueStatus)
	mux.HandleFunc("POST /v1/bookings", s.hold)
	mux.HandleFunc("POST /v1/bookings/{id}/confirm", s.confirm)
	log.Println("booking listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

// ---- waiting queue ----
// redis sorted set, score = join time -> first come first served, ZRANK = your position

func (s *server) joinQueue(w http.ResponseWriter, r *http.Request) {
	userID, ok := user(w, r)
	if !ok {
		return
	}
	event := r.PathValue("event")
	ctx := r.Context()

	queued, err := s.rdb.SIsMember(ctx, "queued-events", event).Result()
	if err != nil {
		serverError(w, err)
		return
	}
	if !queued {
		http.Error(w, "this event has no queue, book directly", http.StatusBadRequest)
		return
	}
	// NX -> joining twice keeps your old place
	err = s.rdb.ZAddNX(ctx, queueKey(event), redis.Z{Score: float64(time.Now().UnixMicro()), Member: userID}).Err()
	if err != nil {
		serverError(w, err)
		return
	}
	s.queueStatus(w, r)
}

// client polls this every few seconds
func (s *server) queueStatus(w http.ResponseWriter, r *http.Request) {
	userID, ok := user(w, r)
	if !ok {
		return
	}
	event := r.PathValue("event")
	ctx := r.Context()

	ttl, err := s.rdb.TTL(ctx, passKey(event, userID)).Result()
	if err != nil {
		serverError(w, err)
		return
	}
	if ttl > 0 {
		writeJSON(w, http.StatusOK, map[string]any{"status": "your_turn", "expires_in_seconds": int(ttl.Seconds())})
		return
	}
	rank, err := s.rdb.ZRank(ctx, queueKey(event), userID).Result()
	if errors.Is(err, redis.Nil) {
		http.Error(w, "not in the queue", http.StatusNotFound)
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":      "waiting",
		"position":    rank + 1,
		"eta_seconds": (rank + 1) / admitPerSecond,
	})
}

// admitter: every second let the next N users in by giving them a pass
// runs on every replica, but the per second lock means only one of them admits each second
func (s *server) admitter() {
	me := newID()
	for range time.Tick(time.Second) {
		ctx := context.Background()
		lock := fmt.Sprintf("queue-admitter:%d", time.Now().Unix())
		won, err := s.rdb.SetNX(ctx, lock, me, 2*time.Second).Result()
		if err != nil || !won {
			continue
		}
		events, err := s.rdb.SMembers(ctx, "queued-events").Result()
		if err != nil {
			log.Println("admitter:", err)
			continue
		}
		for _, event := range events {
			users, err := s.rdb.ZPopMin(ctx, queueKey(event), admitPerSecond).Result()
			if err != nil || len(users) == 0 {
				continue
			}
			pipe := s.rdb.Pipeline()
			for _, u := range users {
				pipe.Set(ctx, passKey(event, u.Member.(string)), 1, passTTL)
			}
			if _, err := pipe.Exec(ctx); err != nil {
				log.Println("admitter:", err)
			}
		}
	}
}

// ---- booking ----

// hold: lock the seats in redis for 10 mins and create a held booking
func (s *server) hold(w http.ResponseWriter, r *http.Request) {
	userID, ok := user(w, r)
	if !ok {
		return
	}
	var req struct {
		EventID string   `json:"event_id"`
		SeatIDs []string `json:"seat_ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.EventID == "" || len(req.SeatIDs) == 0 || len(req.SeatIDs) > maxSeats {
		http.Error(w, fmt.Sprintf("send event_id and 1 to %d seat_ids", maxSeats), http.StatusBadRequest)
		return
	}
	ctx := r.Context()

	// big event -> you need a pass from the queue
	queued, err := s.rdb.SIsMember(ctx, "queued-events", req.EventID).Result()
	if err != nil {
		serverError(w, err)
		return
	}
	if queued {
		n, err := s.rdb.Exists(ctx, passKey(req.EventID, userID)).Result()
		if err != nil {
			serverError(w, err)
			return
		}
		if n == 0 {
			http.Error(w, "big event, join the queue first: POST /v1/queue/"+req.EventID, http.StatusForbidden)
			return
		}
	}

	// seats must exist and not be booked yet
	var free int
	err = s.db.QueryRow(ctx, `
		select count(distinct s.seat_id) from seats s
		where s.event_id = $1 and s.seat_id = any($2)
		and not exists (select 1 from booked_seats b where b.event_id = s.event_id and b.seat_id = s.seat_id)`,
		req.EventID, req.SeatIDs).Scan(&free)
	if err != nil {
		serverError(w, err)
		return
	}
	if free != len(req.SeatIDs) {
		http.Error(w, "some seats are already booked or don't exist", http.StatusConflict)
		return
	}

	id := newID()
	keys := holdKeys(req.EventID, req.SeatIDs)
	got, err := holdScript.Run(ctx, s.rdb, keys, id, int(holdTTL.Seconds())).Int()
	if err != nil {
		serverError(w, err)
		return
	}
	if got == 0 {
		http.Error(w, "some seats are held by someone else, try other seats", http.StatusConflict)
		return
	}

	expiresAt := time.Now().Add(holdTTL)
	_, err = s.db.Exec(ctx, `
		insert into bookings (id, user_id, event_id, seat_ids, expires_at)
		values ($1, $2, $3, $4, $5)`,
		id, userID, req.EventID, req.SeatIDs, expiresAt)
	if err != nil {
		releaseScript.Run(context.Background(), s.rdb, keys, id)
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"booking_id": id, "status": "held", "expires_at": expiresAt})
}

// confirm: called after payment, turns the held seats into booked seats
func (s *server) confirm(w http.ResponseWriter, r *http.Request) {
	userID, ok := user(w, r)
	if !ok {
		return
	}
	var req struct {
		PaymentID string `json:"payment_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.PaymentID == "" {
		http.Error(w, "send payment_id", http.StatusBadRequest)
		return
	}
	id := r.PathValue("id")
	ctx := r.Context()

	tx, err := s.db.Begin(ctx)
	if err != nil {
		serverError(w, err)
		return
	}
	defer tx.Rollback(ctx)

	// row lock -> if confirm is called twice at once, the 2nd waits and sees confirmed
	var owner int64
	var eventID, status string
	var seats []string
	err = tx.QueryRow(ctx,
		`select user_id, event_id, seat_ids, status from bookings where id = $1 for update`, id,
	).Scan(&owner, &eventID, &seats, &status)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && strconv.FormatInt(owner, 10) != userID) {
		http.Error(w, "booking not found", http.StatusNotFound)
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	switch status {
	case "confirmed":
		writeJSON(w, http.StatusOK, map[string]any{"booking_id": id, "status": status})
		return
	case "expired":
		http.Error(w, "hold expired, payment will be refunded", http.StatusGone)
		return
	}

	// holds must still be ours
	keys := holdKeys(eventID, seats)
	holds, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		serverError(w, err)
		return
	}
	for _, h := range holds {
		if h != id {
			tx.Exec(ctx, `update bookings set status = 'expired' where id = $1`, id)
			tx.Commit(ctx)
			http.Error(w, "hold expired, payment will be refunded", http.StatusGone)
			return
		}
	}

	_, err = tx.Exec(ctx, `
		insert into booked_seats (event_id, seat_id, booking_id)
		select $1, unnest($2::text[]), $3`, eventID, seats, id)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		http.Error(w, "seat already booked", http.StatusConflict)
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	_, err = tx.Exec(ctx, `update bookings set status = 'confirmed', payment_id = $2 where id = $1`, id, req.PaymentID)
	if err != nil {
		serverError(w, err)
		return
	}
	if err := tx.Commit(ctx); err != nil {
		serverError(w, err)
		return
	}

	releaseScript.Run(context.Background(), s.rdb, keys, id)
	writeJSON(w, http.StatusOK, map[string]any{"booking_id": id, "status": "confirmed"})
}

// {event} is a redis hash tag -> all keys of one event land on the same cluster node
func holdKeys(eventID string, seats []string) []string {
	keys := make([]string, len(seats))
	for i, seat := range seats {
		keys[i] = fmt.Sprintf("hold:{%s}:%s", eventID, seat)
	}
	return keys
}

func queueKey(event string) string        { return fmt.Sprintf("queue:{%s}", event) }
func passKey(event, userID string) string { return fmt.Sprintf("pass:{%s}:%s", event, userID) }

// step 1: user comes from a header, later Kong checks the JWT and sets it
func user(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.Header.Get("X-User-Id")
	if _, err := strconv.ParseInt(id, 10, 64); err != nil {
		http.Error(w, "missing X-User-Id", http.StatusUnauthorized)
		return "", false
	}
	return id, true
}

func newID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func serverError(w http.ResponseWriter, err error) {
	log.Println(err)
	http.Error(w, "something went wrong", http.StatusInternalServerError)
}
