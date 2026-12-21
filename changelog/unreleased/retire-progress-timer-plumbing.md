type: internal

The loader no longer carries its own progress-timer injection: an internal test constructor, a field and a `CreateProgressTimer` override are gone, and progress timing comes from the base class as in the other ETL libraries (ETL-Abstractions#352). Progress reporting is unchanged.
