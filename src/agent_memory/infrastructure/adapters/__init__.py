"""Port adapter implementations (Design Spec §4.4).

- `clock`: SystemClock and test-injectable ManualClock/FrozenClock (Design Spec §3.7);
- `idgen`: UUIDv7 and random tokens (Design Spec §5.1);
- `artifact_store`: local content-addressed storage (Design Spec §3.3, §3.4, §8.2);
- `staging_store`: recoverable intermediate results for models and projections (Design Spec §3.4);
- `key_provider`: envelope encryption and crypto-shredding (Design Spec §15.6).
"""
