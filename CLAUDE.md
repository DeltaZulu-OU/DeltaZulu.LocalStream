# DeltaZulu estate context

## Type contract
KQL is the type system for all typed libraries. `DeltaZulu.Kql` owns it and
wraps `Microsoft.Azure.Kusto.Language`.

The type is DECLARED, never INSPECTED. Never derive a KQL type by examining
a CLR value's runtime type. If you find code doing that, it is a defect.

## Current dependency identity (CON-0006)
DeltaZulu.Kql 2.0.0, DeltaZulu.Rx.Kql 1.0.0, Agent and Platform use
Microsoft.Azure.Kusto.Language [12.4.1] exact in the current qualified graphs.
Recompile and qualify actual packed consumers when changing that dependency;
do not reintroduce the obsolete 9.2.0 version span. Libraries without a direct
Kusto dependency must not add one merely for alignment.

## Hard constraints
- Kusto.Language contains NO CLR type mapping.
- KQL `datetime` is UTC-only. Carrier is `System.DateTime`, Kind=Utc.
  NEVER `DateTimeOffset`.
- KQL `decimal` maps to `System.Decimal` here (narrowing; KI-002).
- `TryNormalize` reports normal conversion failures per field; invalid API
  arguments, cancellation and resource exhaustion are not ordinary data loss.
  Retain reported Narrowed values; otherwise reject unsupported conversions.
- Keep collection absence (ForwardNullReason / catalogue collection reasons)
  separate from KqlLossReason (conversion, Kql-owned). Carry sparse loss
  evidence and declared type; never infer or translate collection reasons.
- Canonical timespan unit is TICKS (100ns). The registry's microseconds
  default is a factor-of-ten defect.
- No `_ =>` fallthrough over a closed DeltaZulu enum.
- Do not re-expose anything `ScalarSymbol` already answers.
- LocalStream and DurableBuffer are PAYLOAD-OPAQUE. Never add
  DeltaZulu.Kql or a Kusto.Language pin to them.

## Repos
Contract: DeltaZulu.Kql        Typed: Parse, LogCluster, Forward
Opaque:   LocalStream, DurableBuffer
Apps:     Agent, Platform
Docs:     DeltaZulu-OU/docs — all ADRs, architecture, roadmaps

## Pre-release compatibility (DEC-0039)
No backward compatibility obligations for prior DeltaZulu development versions.
Retain current-component interoperability, evidence integrity, recovery and
external dependency constraints. Use the central consolidated roadmap.

## Rule
Deleting a project, public type, or line of work requires either a status
note on the governing Decision or a new Decision with status `Rejected`.
