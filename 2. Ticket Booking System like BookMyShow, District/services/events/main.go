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
	"strings"
	"time"

	"github.com/gocql/gocql"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type server struct {
	cass  *gocql.Session
	db    *pgxpool.Pool
	rdb   *redis.Client
	kafka *kafka.Writer
}

type event struct {
	ID         string    `json:"id"`
	Title      string    `json:"title"`
	Venue      string    `json:"venue"`
	City       string    `json:"city"`
	StartsAt   time.Time `json:"starts_at"`
	HighDemand bool      `json:"high_demand"` // true -> booking only through the waiting queue
}

type seat struct {
	ID     string `json:"seat_id"`
	Price  int    `json:"price"`
	Status string `json:"status"` // available / held / booked
}

func main() {
	ctx := context.Background()
	cass, err := cassandra(env("CASSANDRA_HOSTS", "localhost"))
	if err != nil {
		log.Fatal(err)
	}
	db, err := pgxpool.New(ctx, env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/tickets"))
	if err != nil {
		log.Fatal(err)
	}
	opt, err := redis.ParseURL(env("REDIS_URL", "redis://localhost:6379"))
	if err != nil {
		log.Fatal(err)
	}
	w := &kafka.Writer{
		Addr:                   kafka.TCP(strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ",")...),
		Topic:                  "events",
		Balancer:               &kafka.Hash{}, // same event id -> same partition -> updates stay in order
		AllowAutoTopicCreation: true,
	}
	s := &server{cass: cass, db: db, rdb: redis.NewClient(opt), kafka: w}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/events", s.create)
	mux.HandleFunc("GET /v1/events/{id}", s.event)
	mux.HandleFunc("GET /v1/events/{id}/seats", s.seats)
	log.Println("events listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func cassandra(hosts string) (*gocql.Session, error) {
	cluster := gocql.NewCluster(strings.Split(hosts, ",")...)
	cluster.Consistency = gocql.LocalQuorum // writes go to most replicas
	s, err := cluster.CreateSession()
	if err != nil {
		return nil, err
	}
	err = s.Query(`create keyspace if not exists tickets
		with replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`).Exec()
	if err != nil {
		return nil, err
	}
	err = s.Query(`create table if not exists tickets.events (
		id text primary key, title text, venue text, city text, starts_at timestamp, high_demand boolean)`).Exec()
	return s, err
}

// create: details -> cassandra, seats -> postgres, then kafka tells search about it
func (s *server) create(w http.ResponseWriter, r *http.Request) {
	var req struct {
		event
		Rows        []string `json:"rows"`          // ["A", "B", ...]
		SeatsPerRow int      `json:"seats_per_row"` // A1..A{n}
		Price       int      `json:"price"`         // in paise
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Title == "" || req.City == "" ||
		req.StartsAt.IsZero() || len(req.Rows) == 0 || req.SeatsPerRow < 1 || req.SeatsPerRow > 1000 {
		http.Error(w, "send title, venue, city, starts_at, rows, seats_per_row (1-1000), price", http.StatusBadRequest)
		return
	}
	e := req.event
	e.ID = newID()
	ctx := r.Context()

	err := s.cass.Query(`insert into tickets.events (id, title, venue, city, starts_at, high_demand) values (?, ?, ?, ?, ?, ?)`,
		e.ID, e.Title, e.Venue, e.City, e.StartsAt, e.HighDemand).WithContext(ctx).Exec()
	if err != nil {
		serverError(w, err)
		return
	}

	_, err = s.db.Exec(ctx, `
		insert into seats (event_id, seat_id, price)
		select $1, r || n, $3 from unnest($2::text[]) r, generate_series(1, $4::int) n`,
		e.ID, req.Rows, req.Price, req.SeatsPerRow)
	if err != nil {
		serverError(w, err)
		return
	}

	if e.HighDemand {
		if err := s.rdb.SAdd(ctx, "queued-events", e.ID).Err(); err != nil {
			serverError(w, err)
			return
		}
	}

	msg, _ := json.Marshal(e)
	if err := s.kafka.WriteMessages(ctx, kafka.Message{Key: []byte(e.ID), Value: msg}); err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, e)
}

func (s *server) event(w http.ResponseWriter, r *http.Request) {
	var e event
	err := s.cass.Query(`select id, title, venue, city, starts_at, high_demand from tickets.events where id = ?`, r.PathValue("id")).
		WithContext(r.Context()).
		Consistency(gocql.One). // reads from any one replica -> always available, maybe a bit stale
		Scan(&e.ID, &e.Title, &e.Venue, &e.City, &e.StartsAt, &e.HighDemand)
	if errors.Is(err, gocql.ErrNotFound) {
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
	id := r.PathValue("id")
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

	seats := []seat{}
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
		writeJSON(w, http.StatusOK, seats)
		return
	}

	keys := make([]string, len(seats))
	for i, st := range seats {
		keys[i] = fmt.Sprintf("hold:{%s}:%s", id, st.ID) // same key format as booking service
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
