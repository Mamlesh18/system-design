Zookeeper - coordination service for distributed systems, keeps shared config, does leader election/locks and hands out unique ids (like worker ids or id blocks)

Cassandra - nosql db built for heavy writes, spread across many nodes with no master, picks availability over consistency (AP)

Distributed Redis Caching - redis cluster splits keys across many redis nodes (hash slots), each with replicas, the client sends each key to the right node

Kong (API Gateway) - single entry point in front of microservices that does routing, rate limiting, auth (JWT) and load balancing

CAP Theorem - when the network splits, a distributed db can only keep consistency or availability, not both (partition tolerance is a must)

Ingestor Service/CDC (change data capture) - reads every insert/update/delete from the db's log (postgres WAL) and streams it (kafka) so other services like search stay in sync in real time

Elastic Search - search engine for fast full text search (typos, filters, ranking), fed from the main db, never the source of truth
