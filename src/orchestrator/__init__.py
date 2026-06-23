"""
Orchestrator service for the Distributed Load Testing Platform.

This is the control plane — it accepts load test configurations via API,
publishes tasks to the Redis Streams broker, stores results in PostgreSQL,
and exposes metrics for Prometheus to scrape.
"""
