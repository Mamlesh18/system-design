package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

var es = env("ELASTIC_URL", "http://localhost:9200")

// city is a keyword with a lowercase normalizer -> "Mumbai" and "mumbai" both match
const index = `{
  "settings": {"analysis": {"normalizer": {"lower": {"type": "custom", "filter": ["lowercase"]}}}},
  "mappings": {"properties": {
    "title":       {"type": "text"},
    "venue":       {"type": "text"},
    "city":        {"type": "keyword", "normalizer": "lower"},
    "starts_at":   {"type": "date"},
    "high_demand": {"type": "boolean"}
  }}
}`

func main() {
	// 400 = index already exists, that's fine
	if _, err := call(http.MethodPut, "/events", []byte(index)); err != nil && !strings.Contains(err.Error(), "400") {
		log.Fatal(err)
	}
	go indexer(context.Background())

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/search", search)
	log.Println("search listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

// indexer: kafka "events" topic -> elastic search
// commit the offset only after es has the doc, so a crash never loses an event
func indexer(ctx context.Context) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		GroupID: "search-indexer", // every search replica shares the partitions
		Topic:   "events",
	})
	defer r.Close()

	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			log.Println("kafka:", err)
			time.Sleep(time.Second)
			continue
		}
		// PUT by id is idempotent -> a replayed message just overwrites the same doc
		for {
			_, err := call(http.MethodPut, "/events/_doc/"+string(m.Key), m.Value)
			if err == nil {
				break
			}
			log.Println("index failed, retrying:", err)
			time.Sleep(time.Second)
		}
		if err := r.CommitMessages(ctx, m); err != nil {
			log.Println("commit:", err)
		}
	}
}

// search: GET /v1/search?q=coldplay&city=mumbai&date=2027-01-18
func search(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	must := []any{}
	filter := []any{}

	if text := q.Get("q"); text != "" {
		must = append(must, map[string]any{"multi_match": map[string]any{
			"query": text, "fields": []string{"title^2", "venue"}, "fuzziness": "AUTO", // typos ok
		}})
	}
	if city := q.Get("city"); city != "" {
		filter = append(filter, map[string]any{"term": map[string]any{"city": city}})
	}
	if date := q.Get("date"); date != "" {
		day, err := time.Parse("2006-01-02", date)
		if err != nil {
			http.Error(w, "date must be YYYY-MM-DD", http.StatusBadRequest)
			return
		}
		filter = append(filter, map[string]any{"range": map[string]any{"starts_at": map[string]any{"gte": day, "lt": day.AddDate(0, 0, 1)}}})
	} else {
		filter = append(filter, map[string]any{"range": map[string]any{"starts_at": map[string]any{"gte": "now"}}})
	}

	body, _ := json.Marshal(map[string]any{
		"size":  20,
		"query": map[string]any{"bool": map[string]any{"must": must, "filter": filter}},
	})
	res, err := call(http.MethodPost, "/events/_search", body)
	if err != nil {
		log.Println(err)
		http.Error(w, "search is down, try again", http.StatusServiceUnavailable)
		return
	}

	var out struct {
		Hits struct {
			Hits []struct {
				Source json.RawMessage `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(res, &out); err != nil {
		log.Println(err)
		http.Error(w, "something went wrong", http.StatusInternalServerError)
		return
	}
	events := make([]json.RawMessage, len(out.Hits.Hits))
	for i, h := range out.Hits.Hits {
		events[i] = h.Source
	}
	writeJSON(w, http.StatusOK, events)
}

// call: plain http to elastic search, no client library needed
func call(method, path string, body []byte) ([]byte, error) {
	req, err := http.NewRequest(method, es+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	out, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode >= 300 {
		return nil, fmt.Errorf("es %s %s: %d %s", method, path, res.StatusCode, out)
	}
	return out, nil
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
