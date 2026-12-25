import logging
from contextlib import nullcontext
from typing import Any

from opentelemetry import trace

from app.config import get_settings

logger = logging.getLogger("tomato.telemetry")
_tracer = trace.get_tracer("tomato-live")


def setup_telemetry() -> bool:
    """
    Initialize OpenTelemetry tracing when OTEL_ENABLED=true.
    Uses installed opentelemetry-api and safely falls back to no-op tracing if
    OTLP SDK/exporter packages or endpoint are not configured.
    """
    settings = get_settings()
    if not settings.otel_enabled:
        return False

    try:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        resource = Resource.create({"service.name": settings.otel_service_name})
        provider = TracerProvider(resource=resource)
        if settings.otel_exporter_otlp_endpoint:
            exporter = OTLPSpanExporter(endpoint=settings.otel_exporter_otlp_endpoint)
            provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        logger.info(
            "OpenTelemetry tracing initialized",
            extra={"extra_fields": {"endpoint": settings.otel_exporter_otlp_endpoint or "in-memory"}},
        )
        return True
    except ImportError:
        logger.info(
            "OTEL_ENABLED=true but opentelemetry-sdk/exporter not installed; using API no-op tracer"
        )
        return False


def start_span(name: str, attributes: dict[str, Any] | None = None):
    settings = get_settings()
    if not settings.otel_enabled:
        return nullcontext()
    return _tracer.start_as_current_span(name, attributes=attributes or {})
