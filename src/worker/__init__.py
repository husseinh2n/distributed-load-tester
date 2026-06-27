"""
Worker service for the Distributed Load Testing Platform.

This is the data plane -- workers consume task batches from Redis Streams
and execute concurrent HTTP requests against the target URL. Each worker
pod runs independently; multiple pods form the worker fleet.

KEY CONCEPTS THIS SERVICE TEACHES:
- Consumer groups (Redis Streams XREADGROUP)
- asyncio concurrency (semaphore-bounded task pool)
- Graceful shutdown (SIGTERM handling in K8s)
- Prometheus instrumentation from inside a worker
"""
