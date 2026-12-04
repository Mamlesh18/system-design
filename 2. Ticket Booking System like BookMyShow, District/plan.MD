Ticket Booking System like BookMyShow, District
To book events/movies tickets from searching, selecting, payment, booking confirmation

Functional Requirement:
1. User should be able to search a event based on name, date, location
2. User should be able to view the event data and seat map
3. User should be able to book seats, never 2 people on the same seat
4. If huge event user must be kept in queue and let in when they are allowed

Non Functional Requirement:
1. Must be able to handle 100M users per month -> ~40 users/s avg, the real problem is spikes when a big event opens (100k people at once)
2. CAP -> search + event data = available (old results are ok), booking = consistent (double booking is never ok)

API's
GET  /v1/search?q={name}&city={city}&date={date}  -> list of events (elastic search)
POST /v1/events                                   -> create event (admin)
GET  /v1/events/{id}                              -> event details (cassandra)
GET  /v1/events/{id}/seats                        -> seat map (available / held / booked)
POST /v1/queue/{event_id}                         -> join waiting room, get position
GET  /v1/queue/{event_id}                         -> poll position / your turn
POST /v1/bookings          { event_id, seat_ids } -> hold seats 10 mins, returns booking_id
POST /v1/bookings/{id}/confirm   { payment_id }   -> after payment, safe to retry

Where data lives:
cassandra     -> events (id, title, venue, city, starts_at, high_demand) -> read heavy, always available
postgres      -> seats, bookings, booked_seats -> booking needs transactions, cassandra can't do that
elastic search-> events index for search, never the source of truth
redis         -> seat holds, waiting queue, passes, rate limit counters
kafka         -> "events" topic, pipes new/updated events to elastic search

Postgres tables:
seats        -> event_id, seat_id, price                         (pk event_id + seat_id)
bookings     -> id, user_id, event_id, seat_ids, status (held/confirmed/expired), payment_id, expires_at
booked_seats -> event_id, seat_id, booking_id                    (pk event_id + seat_id) <- final guard
no separate ticket table, a confirmed booking is the ticket

HLD
Client -> Load Balancer -> API Gateway (Kong) -> Backend Microservice (Search, Events, Booking) -> Cassandra + Postgres + Redis + Elastic Search
local -> nginx (port 8080) -> Kong -> Kong spreads across service replicas
AWS   -> NLB in front of Kong pods, k8s services spread across pods, no nginx needed there
nginx passes X-Forwarded-For, Kong trusts it -> per ip rate limit sees the real client

Search flow (kafka -> elastic search):
POST /v1/events -> cassandra + postgres seats -> publish to kafka "events" (key = event id)
search service consumes "events" -> PUT into elastic search by id
offset committed only after elastic search has it -> crash never loses an event
PUT by id -> replayed message just overwrites, no duplicates
same event id -> same partition -> updates stay in order
search = fuzzy match on title/venue (typos ok), city filter, date filter, only upcoming events by default
later -> real CDC (debezium reads the db log) instead of the service publishing to kafka itself

Booking flow (no double booking):
POST /bookings -> redis SET hold:{event}:{seat} booking_id NX EX 600 for all seats in one lua script -> all or nothing
someone else has the seat -> 409
POST /confirm -> check holds in redis are still ours -> postgres tx -> insert booked_seats -> unique key stops any double booking even if redis is wrong
hold expired before confirm -> 410 -> refund
confirm called twice -> row lock, 2nd call just returns confirmed
{event} in keys = redis hash tag -> all keys of one event on the same redis cluster node, so lua works

Waiting queue (100k people for a big concert):
event created with high_demand = true -> added to redis set "queued-events"
POST /v1/queue/{event} -> ZADD NX queue:{event} join_time user -> first come first served, joining twice keeps your place
GET  /v1/queue/{event} -> ZRANK = your position + eta, client polls every few secs
admitter runs every 1s -> ZPOPMIN 200 users -> each gets pass:{event}:{user} with 10 min TTL
100k people / 200 per sec -> last person waits ~8 mins
pass = timer, use it in 10 mins or lose it
POST /bookings on a high_demand event without a pass -> 403
admitter runs on every booking replica but a per second redis lock (SET NX) means only one admits each second
why not kafka for this -> kafka can't tell a user their position or let them in at a pace, redis sorted set can
later -> stop admitting when sold out, websocket/SSE instead of polling, bot check before joining

Security
JWT checked at Kong for every endpoint (step 1 uses X-User-Id header)
TLS in transit, disk encryption at rest
never store card data -> payment provider keeps it, we keep payment_id

Rate limit (Kong, per ip):
GET  /v1/search    -> 20/s
GET  /v1/events    -> 50/s
POST /v1/events    -> 1/s (admin)
POST /v1/bookings  -> 5/s
/v1/queue          -> 2/s
later -> per user via JWT, in india many users share one ip on mobile networks

Deploy (AWS EKS):
Client -> NLB -> Kong pods -> events / booking / search pods -> AWS managed data stores
cassandra -> amazon keyspaces (needs tls on 9142 + auth, create table ahead of time)
postgres  -> RDS multi AZ
redis     -> ElastiCache
kafka     -> MSK
elastic   -> OpenSearch (same search api)
dbs are managed by AWS, not inside k8s
images in ECR, one per service
HPA on cpu 70% -> 2 to 20 pods per service, pods spread across AZs
"redis" k8s service = ExternalName to ElastiCache -> same config as docker compose
NLB keeps client ip -> per ip rate limit still works
DATABASE_URL lives in a k8s secret (later -> AWS Secrets Manager + external secrets)

steps:
docker build --build-arg SERVICE=events  -t ACCOUNT.dkr.ecr.REGION.amazonaws.com/tickets-events:v1 .
docker build --build-arg SERVICE=booking -t ACCOUNT.dkr.ecr.REGION.amazonaws.com/tickets-booking:v1 .
docker build --build-arg SERVICE=search  -t ACCOUNT.dkr.ecr.REGION.amazonaws.com/tickets-search:v1 .
docker push all 3
kubectl apply -f k8s/
kubectl -n tickets create configmap kong --from-file=kong.yml
kubectl -n tickets create secret generic tickets-db --from-literal=DATABASE_URL=postgres://USER:PASS@RDS_HOST:5432/tickets?sslmode=require
kubectl -n tickets run psql --rm -i --image=postgres:17 -- psql "postgres://USER:PASS@RDS_HOST:5432/tickets?sslmode=require" < schema.sql

Build order:
1. events + booking with holds and the double booking guard -> done
2. waiting queue -> done
3. search -> kafka + elastic search -> done
later -> JWT at Kong, cleanup job for old held bookings, debezium CDC

Code (Go, lean):
go.mod                     one module
services/events/main.go    create event, details (cassandra), seat map (postgres + redis)
services/booking/main.go   queue + admitter, hold + confirm
services/search/main.go    kafka -> elastic search indexer + search api
schema.sql                 postgres tables
Dockerfile                 one file, builds any service
kong.yml, nginx.conf, dockercompose.yml
k8s/                       base (namespace, config, redis), events, booking, search, kong
