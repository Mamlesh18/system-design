URL Shortener

Write:
Client -> API Gateway (Kong, rate limit) -> Server -> Zookeeper gives a block of IDs (1M per server) -> counter -> base62 -> 7 char code -> store in postgres

Read:
Client -> API Gateway (Kong, rate limit) -> Server -> redis -> (miss) postgres -> put in redis -> 302 redirect

Why base62 and not MD5:
counter is already unique, base62 keeps it unique. MD5 + cut to 7 chars = collisions + retry loop
62^7 = 3.5 trillion codes, enough
302 not 301 -> browser won't cache it, so expiry works and we can count clicks

Expiry:
If user == premium -> expiry date is set by them, if not set then unlimited
If user != premium -> 90 day TTL
redis TTL = min(time left, 24h) -> redis deletes it by itself, no cron needed
on read check expires_at -> if expired return 410
CRON once a day -> delete expired rows from postgres
never reuse a code

Custom url:
must be 8+ chars so it never clashes with generated 7 char codes
unique check in postgres

Table:
urls -> code (pk), long_url, user_id, is_custom, created_at, expires_at
index on expires_at for the cron

Endpoints:
POST   /v1/urls          { long_url, custom_alias?, expires_at? }
GET    /{code}           -> redirect
GET    /v1/urls/{code}   -> details
DELETE /v1/urls/{code}

API Gateway:
Kong, no db, one file -> kong.yml
also load balances across app replicas
rate limit per endpoint, per ip, counters in redis -> same limit no matter which replica you hit
GET    /{code}           -> 50/s
POST   /v1/urls          -> 5/s, 100/min
GET    /v1/urls/{code}   -> 20/s
DELETE /v1/urls/{code}   -> 5/s
over limit -> 429

Scale (target 1000 req/s):
app is stateless -> just add replicas (3 x 2 workers to start)
ids are per worker block from zookeeper -> no clash between replicas
most traffic is redirects -> redis hit, postgres barely touched
postgres pool 10 per worker -> 60 conns, under the default 100
more than ~8 replicas -> add pgbouncer
load test before trusting the number

Later:
check long_url is safe (not malware)
shard postgres by code
click count -> queue, not on redirect path

Code:
keep it lean -> main.py, Dockerfile, kong.yml, dockercompose.yml (kong, app, postgres, redis, zookeeper)
