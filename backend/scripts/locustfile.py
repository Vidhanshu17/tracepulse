import os
import random
import uuid

from locust import HttpUser, between, task

API_KEY = os.getenv("TRACEPULSE_API_KEY", "")


class TelemetryIngestUser(HttpUser):
    wait_time = between(0.05, 0.2)

    @task(4)
    def send_normal_batch(self):
        events = [
            {
                "service_name": "orders-api",
                "method": "GET",
                "endpoint": "/api/v1/orders",
                "status_code": 200,
                "latency_ms": round(random.uniform(15.0, 120.0), 2),
                "message": f"Order fetched {uuid.uuid4().hex[:8]}",
            }
            for _ in range(10)
        ]
        self.client.post(
            "/api/v1/ingest",
            headers={"X-API-Key": API_KEY},
            json={"events": events},
            name="/api/v1/ingest (batch=10)",
        )

    @task(1)
    def send_error_event(self):
        self.client.post(
            "/api/v1/ingest",
            headers={"X-API-Key": API_KEY},
            json={
                "service_name": "orders-api",
                "method": "POST",
                "endpoint": "/api/v1/checkout",
                "status_code": 500,
                "latency_ms": round(random.uniform(600.0, 1400.0), 2),
                "error_type": "PaymentGatewayTimeout",
                "message": f"Order {random.randint(1000, 9999)} failed for {uuid.uuid4()}",
            },
            name="/api/v1/ingest (5xx)",
        )