import itertools
import math
import random

SEED = 256


def generate_batches(queries, batch_size, num_batches, seed=SEED):
    """Pick num_batches distinct batches of batch_size distinct queries, reproducibly.

    queries     : list of query ids (e.g. [1, 2, ..., 22] without 15); must not repeat
    batch_size  : queries per batch
    num_batches : number of batches; at most C(len(queries), batch_size)
    seed        : the same seed and arguments always give the same batches

    Every batch is equally likely, and no batch appears twice. Queries inside a batch keep the
    order they have in `queries`. Returns a list of lists.

    Stable for any count: asking for more batches returns the same batches first, then new ones
    (generate_batches(q, k, 100)[:50] == generate_batches(q, k, 50)). So NUM_BATCHES can be raised
    later without changing batches that were already run.

    Uses its own random.Random(seed), so the result doesn't depend on any other use of the
    random module, and calling it twice with the same arguments gives the same batches.
    """
    if len(set(queries)) != len(queries):
        raise ValueError("queries must not contain duplicates")
    if not 1 <= batch_size <= len(queries):
        raise ValueError(f"batch_size must be between 1 and {len(queries)}, got {batch_size}")
    total = math.comb(len(queries), batch_size)
    if not 0 <= num_batches <= total:
        raise ValueError(f"num_batches must be between 0 and {total} (all batches of {batch_size} "
                         f"from {len(queries)} queries), got {num_batches}")

    rng = random.Random(seed)
    indices = range(len(queries))
    if total <= 1_000_000:
        # Few enough to list: put all combinations in one seeded random order and take the first
        # num_batches. The order doesn't depend on num_batches, so every count shares a prefix.
        combinations = list(itertools.combinations(indices, batch_size))
        rng.shuffle(combinations)
        chosen = combinations[:num_batches]
    else:
        # Too many to list: draw random batches one after another and skip repeats. Each draw
        # doesn't depend on num_batches either, so this is stable for any count as well.
        seen = set()
        chosen = []
        while len(chosen) < num_batches:
            batch = tuple(sorted(rng.sample(indices, batch_size)))
            if batch not in seen:
                seen.add(batch)
                chosen.append(batch)
    return [[queries[i] for i in batch] for batch in chosen]
