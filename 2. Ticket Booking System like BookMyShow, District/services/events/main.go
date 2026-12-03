package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type server struct {
	db  *pgxpool.Pool
	rdb *redis.Client
}

type event struct {
	ID       int64     `json:"id"`
	Title    string    `json:"title"`
	Venue    string    `json:"venue"`
	City     string    `json:"city"`
	StartsAt time.Time `json:"starts_at"`
}

type seat struct {
	ID     string `json:"seat_id"`
	Price  int    `json:"price"`
	Status string `json:"status"` // available / held / booked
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
	mux.HandleFunc("GET /v1/events/{id}", s.event)
	mux.HandleFunc("GET /v1/events/{id}/seats", s.seats)
	log.Println("events listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func (s *server) event(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "bad event id", http.StatusBadRequest)
		return
	}

	var e event
	err = s.db.QueryRow(r.Context(),
		`select id, title, venue, city, starts_at from events where id = $1`, id,
	).Scan(&e.ID, &e.Title, &e.Venue, &e.City, &e.StartsAt)
	if errors.Is(err, pgx.ErrNoRows) {
		http.Error(w, "event not found", http.StatusNotFound)
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, e)
}

// seats: booked comes from postgres, held comes from redis, rest is available
func (s *server) seats(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "bad event id", http.StatusBadRequest)
		return
	}

	rows, err := s.db.Query(r.Context(), `
		select s.seat_id, s.price, b.seat_id is not null
		from seats s left join booked_seats b using (event_id, seat_id)
		where s.event_id = $1
		order by s.seat_id`, id)
	if err != nil {
		serverError(w, err)
		return
	}
	defer rows.Close()

	var seats []seat
	for rows.Next() {
		var st seat
		var booked bool
		if err := rows.Scan(&st.ID, &st.Price, &booked); err != nil {
			serverError(w, err)
			return
		}
		st.Status = "available"
		if booked {
			st.Status = "booked"
		}
		seats = append(seats, st)
	}
	if err := rows.Err(); err != nil {
		serverError(w, err)
		return
	}
	if len(seats) == 0 {
		writeJSON(w, http.StatusOK, []seat{})
		return
	}

	keys := make([]string, len(seats))
	for i, st := range seats {
		keys[i] = fmt.Sprintf("hold:{%d}:%s", id, st.ID) // same key format as booking service
	}
	held, err := s.rdb.MGet(r.Context(), keys...).Result()
	if err != nil {
		serverError(w, err)
		return
	}
	for i, h := range held {
		if h != nil && seats[i].Status == "available" {
			seats[i].Status = "held"
		}
	}
	writeJSON(w, http.StatusOK, seats)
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
