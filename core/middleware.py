import logging
import time
import uuid

from .metrics import HTTP_REQUEST_DURATION

access_log = logging.getLogger("livegift.access")


class RequestContextMiddleware:
    """Outermost middleware: request ID, latency metric and one access-log line.

    - Reuses an incoming X-Request-ID (so a trace can follow a request across
      services) or generates one, and echoes it on the response.
    - Records latency per *named route* ("stream-gifts"), not per raw path
      ("/api/streams/8812/gifts/"), so metrics don't explode into one time
      series per stream ID.
    """

    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        request.request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        start = time.perf_counter()

        response = self.get_response(request)

        elapsed = time.perf_counter() - start
        match = getattr(request, "resolver_match", None)
        route = (match.view_name or match.route) if match else "unmatched"
        HTTP_REQUEST_DURATION.labels(request.method, route, response.status_code).observe(elapsed)

        response["X-Request-ID"] = request.request_id
        access_log.info(
            "method=%s route=%s status=%s duration_ms=%.1f user=%s request_id=%s",
            request.method,
            route,
            response.status_code,
            elapsed * 1000,
            getattr(getattr(request, "user", None), "pk", None),
            request.request_id,
        )
        return response
