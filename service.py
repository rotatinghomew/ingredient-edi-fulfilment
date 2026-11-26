"""Compatibility import for code that expects a top-level ``service`` module."""
from delivery_service.service import DeliveryService

__all__ = ["DeliveryService"]
