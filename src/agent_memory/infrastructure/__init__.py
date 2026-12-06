"""Infrastructure layer (Design Spec §4.3, §4.4).

Provides adapter implementations for `domain.ports`: clock, ID generation,
content-addressed artifact storage, staging, and key management.
Dependency direction: infrastructure -> domain / platform; must not depend on application.
"""
