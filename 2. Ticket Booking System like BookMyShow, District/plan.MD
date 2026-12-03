Ticket Booking System like BookMyShow, District
To book events/movies tickets from searching, selecting, payment, booking confirmation

Functional Requirement:
1. User should be able to search a event based on name, date, location
2. User should be able to view the event data and seat map
3. User should be able to book seats, never 2 people on the same seat
4. If huge event user must be kept in queue and let in when they are allowed

Non Functional Requirement:
1. Must be able to handle 100M users per month -> ~40 users/s avg, the real problem is spikes when a big event opens
2. CAP -> search = available (old results are ok), booking = consistent (double booking is never ok)

API's
GET  /v1/search?q={name}&city={city}&date={date}  -> list of events
GET  /v1/events/{id}                              -> event details
GET  /v1/events/{id}/seats                        -> seat map (available / held / booked)
POST /v1/events/{id}/queue                        -> join waiting room, get position
POST /v1/bookings          { event_id, seat_ids } -> hold seats 10 mins, returns booking_id
POST /v1/bookings/{id}/confirm   { payment_id }   -> after payment, safe to retry

Schema's
events       -> id, title, venue, city, starts_at
seats        -> event_id, seat_id, price                         (pk event_id + seat_id)
bookings     -> id, user_id, event_id, seat_ids, status (held/confirmed/expired), payment_id, expires_at
booked_seats -> event_id, seat_id, booking_id                    (pk event_id + seat_id) <- final guard
no separate ticket table, a confirmed booking is the ticket

HLD
Client -> Load Balancer -> API Gateway (Kong) -> Backend Microservice (Search, Events, Booking) -> Postgres + Redis
local -> nginx (port 8080) -> Kong -> Kong spreads across service replicas
AWS   -> NLB in front of Kong pods, k8s services spread across pods, no nginx needed there
nginx passes X-Forwarded-For, Kong trusts it -> per ip rate limit sees the real client

Booking flow (no double booking):
POST /bookings -> redis SET hold:{event}:{seat} booking_id NX EX 600 for all seats in one lua script -> all or nothing
someone else has the seat -> 409
POST /confirm -> check holds in redis are still ours -> postgres tx -> insert booked_seats -> unique key stops any double booking even if redis is wrong
hold expired before confirm -> 410 -> refund
confirm called twice -> row lock, 2nd call just returns confirmed
hold keys use {event} hash tag -> all seats of one event sit on the same redis cluster node, so lua works

Waiting queue (big events):
not kafka -> user needs a position and to be let in at a pace
redis sorted set -> ZADD queue:{event} time user -> ZRANK = position
let in N users/s -> give them a pass with a TTL -> booking service only accepts users with a pass

Search:
step 1 -> postgres text search
step 2 -> elastic search, synced from postgres with CDC (debezium -> kafka -> search service)

Why not cassandra:
postgres + redis cache handles this load easily, one source of truth is simpler

Security
JWT checked at Kong for every endpoint (step 1 uses X-User-Id header)
TLS in transit, disk encryption at rest
never store card data -> payment provider keeps it, we keep payment_id

Rate limit (Kong, per ip):
GET  /v1/events    -> 50/s
POST /v1/bookings  -> 5/s

Deploy (AWS EKS):
Client -> NLB -> Kong pods -> events / booking pods -> RDS postgres (multi AZ) + ElastiCache redis
dbs are managed by AWS, not inside k8s
images in ECR, one per service
HPA on cpu 70% -> 2 to 20 pods per service, pods spread across AZs
"redis" k8s service = ExternalName to ElastiCache -> same config as docker compose
NLB keeps client ip -> per ip rate limit still works
DATABASE_URL lives in a k8s secret (later -> AWS Secrets Manager + external secrets)

steps:
docker build --build-arg SERVICE=events  -t ACCOUNT.dkr.ecr.REGION.amazonaws.com/tickets-events:v1 .
docker build --build-arg SERVICE=booking -t ACCOUNT.dkr.ecr.REGION.amazonaws.com/tickets-booking:v1 .
docker push both
kubectl apply -f k8s/
kubectl -n tickets create configmap kong --from-file=kong.yml
kubectl -n tickets create secret generic tickets-db --from-literal=DATABASE_URL=postgres://USER:PASS@RDS_HOST:5432/tickets?sslmode=require
kubectl -n tickets run psql --rm -i --image=postgres:17 -- psql "postgres://USER:PASS@RDS_HOST:5432/tickets?sslmode=require" < schema.sql

Build order:
1. events + booking with holds and the double booking guard
2. waiting queue
3. search -> postgres first, then elastic search + CDC
later -> JWT at Kong, cleanup job for old held bookings

Code (Go, lean):
go.mod                     one module
services/events/main.go    event details + seat map
services/booking/main.go   hold + confirm
services/search/main.go    step 3
schema.sql                 tables + seed data
Dockerfile                 one file, builds any service
kong.yml, nginx.conf, dockercompose.yml
k8s/                       base (namespace, config, redis), events, booking, kong
