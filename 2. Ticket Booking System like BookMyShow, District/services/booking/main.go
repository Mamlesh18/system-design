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
	holdTTL  = 10 * time.Minute
	maxSeats = 10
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

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/bookings", s.hold)
	mux.HandleFunc("POST /v1/bookings/{id}/confirm", s.confirm)
	log.Println("booking listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

// hold: lock the seats in redis for 10 mins and create a held booking
func (s *server) hold(w http.ResponseWriter, r *http.Request) {
	userID, ok := user(w, r)
	if !ok {
		return
	}
	var req struct {
		EventID int64    `json:"event_id"`
		SeatIDs []string `json:"seat_ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.SeatIDs) == 0 || len(req.SeatIDs) > maxSeats {
		http.Error(w, fmt.Sprintf("send event_id and 1 to %d seat_ids", maxSeats), http.StatusBadRequest)
		return
	}
	ctx := r.Context()

	// seats must exist and not be booked yet
	var free int
	err := s.db.QueryRow(ctx, `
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
	var owner, eventID int64
	var seats []string
	var status string
	err = tx.QueryRow(ctx,
		`select user_id, event_id, seat_ids, status from bookings where id = $1 for update`, id,
	).Scan(&owner, &eventID, &seats, &status)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && owner != userID) {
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

// {event} is a redis hash tag -> all seats of one event land on the same cluster node
func holdKeys(eventID int64, seats []string) []string {
	keys := make([]string, len(seats))
	for i, seat := range seats {
		keys[i] = fmt.Sprintf("hold:{%d}:%s", eventID, seat)
	}
	return keys
}

// step 1: user comes from a header, later Kong checks the JWT and sets it
func user(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.Header.Get("X-User-Id"), 10, 64)
	if err != nil {
		http.Error(w, "missing X-User-Id", http.StatusUnauthorized)
		return 0, false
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
