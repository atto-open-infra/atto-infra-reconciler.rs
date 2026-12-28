# Incremental planner

Resource revisions and dependency edges are observed inputs. A change propagates through the desired graph; unchanged unrelated nodes remain untouched. Deletes follow reverse observed graph order. Missing dependencies, cycles, zero revisions and revision regression fail closed. This is a pure deterministic planner; provider authorization, CAS execution, reconciliation journals, retries and externally observed drift must be added before using it to mutate real infrastructure.
