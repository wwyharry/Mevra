"""API transport layer (Design Spec §5.6 common command results & error semantics, §18.4 health checks).

Boundary (Design Spec §4.3): the `api` layer handles transport orchestration only — request
validation, error mapping, and dependency container assembly. All business semantics are
delegated to `application` services (DTO protocols) without bypassing `application` to
access `infrastructure` business tables directly.
"""
