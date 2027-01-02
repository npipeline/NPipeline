## Highlights

This release fixes a bug that loses data. With item-level lineage enabled, a node that emits more items than it reads could drop the extra items, and the run still succeeded. Long runs could also stop responding. If you use `EnableItemLevelLineage`, upgrade to this release.

Lineage is also more precise. Every item that a split, join, aggregate, or batch makes has its own correlation ID and names the items that it came from. Lineage with default sampling also costs less: in our benchmarks, a join runs about twice as fast as in 0.74.0, and an aggregate about four times as fast.

Pipelines that don't use item-level lineage aren't affected.

**If you store or query lineage records, read "Splits, joins, aggregates, and batches give their outputs new correlation IDs" before you upgrade.**

## Fixed: lost items and runs that stop responding

These problems happen only when item-level lineage is enabled:

| Node | What happened in earlier versions |
| --- | --- |
| `AddUnbatcher`, `AddReadOnlyCollectionUnbatcher`, and custom stream transforms that don't declare a cardinality | Items after the first output for each input were lost. Streams of more than about 100 inputs could stop responding. |
| Custom stream transforms that declare a `[TransformCardinality]` other than one-to-one | When the node exceeded `MaterializationCap`, items were lost with both the `Degrade` and the `WarnContinue` policy. |
| Joins and aggregates | No results were delivered until the input ended, and every input was held in memory. |

Lineage no longer changes what a node delivers. If it can't tell which input an output came from, it delivers the output with new lineage and logs a warning. Joins and aggregates that extend the built-in base classes deliver each result when it's ready.

To check whether an earlier run lost items, compare the number of items that your sink received with a run that has lineage disabled.

## Breaking changes

### Splits, joins, aggregates, and batches give their outputs new correlation IDs

A correlation ID now stands for one item. Transforms, filters, and routes keep an item's ID, as before. Where one item becomes several, or several become one, each output gets a new ID, and the inputs end there:

| Node | Output | Input |
| --- | --- | --- |
| `AddSelectMany`, `AddUnbatcher` | Names the item that it was split from | Ends with `Emitted`, and the number of outputs |
| Joins | Names the items that matched | Ends with `Joined`, or with `ConsumedWithoutEmission` if it never matched |
| Aggregates | Names the items in its group | Ends with `Aggregated`, or with `ConsumedWithoutEmission` if it arrived too late |
| `AddBatcher` | Names the items in the batch | Ends with `Aggregated` |

Earlier versions reused the ID of one of the inputs. All of an aggregate's results had the same ID, and a batch could have the ID and history of an item that wasn't in it.

If you read lineage records, make the following changes:

- To trace an item back to its source, follow `ContributorCorrelationIds` from record to record. Filtering by one `CorrelationId` returns the records of that item only.
- Expect final records (`IsTerminal` is `true`) from splits, joins, aggregates, and batches, and not only from sinks, filters, and dead letters.
- Expect one final record for each item that reaches a sink. Earlier versions wrote one for each ID, so some delivered items had none.
- Plan for more records if your pipeline splits or combines items.

For the full rules, see [Item identity](https://github.com/npipeline/NPipeline/blob/main/docs/extensions/lineage.md#item-identity).

### `LineageOptions` has two new constructor parameters

`SampleFirst` and `MaxContributorsPerRecord` are optional and come last, so your code compiles without changes. Recompile any library that calls the constructor. If you deconstruct `LineageOptions` by position, add the two values.

### Lineage warnings go to your logger

Warnings about mismatched item counts and the materialization cap are now written to the pipeline's `ILogger`, in the `NPipeline.Lineage` category. They used to go to `System.Diagnostics.Trace`, where most apps never saw them. You might see warnings that were always there. To turn them off, set `WarnOnMismatch = false`.

## New

- **Track the first items of every run.** Set `SampleFirst` to collect lineage for that many of the first items of each source, before `SampleEvery` applies to the rest. Short runs then always have complete items to look at:

  ```csharp
  builder.EnableItemLevelLineage(options => options with { SampleFirst = 100, SampleEvery = 1_000 });
  ```

- **Look up a dead letter's history.** `DeadLetterEnvelope.Attribution.CorrelationId` is now set for items that a transform or a join dead-letters while item-level lineage is enabled. It used to be `null`.
- **See what an item was really made from.** Joins, aggregates, and batches name their actual inputs without an `ILineageMapper`. Without a mapper, joins and aggregates used to name every input of the node, and batches named none.
- **Limit long contributor lists.** A record lists at most 100 contributors. To change that, set `MaxContributorsPerRecord`. `InputContributorCount` is always the full number.

## Performance

Time and allocations per input item on .NET 10 with the `FastLineage` preset, compared with 0.74.0. The nodes do almost no work, so nearly all of the time is overhead:

| Case | Before | After |
| --- | --- | --- |
| Keyed join | 2,540 ns, 1,340 B | 1,130 ns, 810 B |
| Aggregate | 660 ns, 320 B | 160 ns, 105 B |
| Batches of 50 | 1,100 ns, 450 B | 560 ns, 190 B |
| `AddSelectMany`, three outputs for each input | 1,400 ns, 1,020 B | 1,500 ns, 670 B |
| Three transforms | 1,860 ns, 1,180 B | 1,960 ns, 880 B |

When every item is tracked, `AddSelectMany` takes about 15% longer and allocates about 60% more, because each output now has its own records.
