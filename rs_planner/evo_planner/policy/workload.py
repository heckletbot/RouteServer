# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""The workload a decision scores: completed usage between two router snapshots, the decode population, and the
slices of an interval (``--slice-secs``, 60 s by default). Inputs are completed usage and a sampled execution population, never trace future
outputs.
"""
from bisect import bisect_left
import math

from evo_planner.utils import positive


def _counter(snapshot, key):
    """One counter of a router workload snapshot, with the optional fields' semantic default.

    A vLLM router adapter (RouteServer's planner adapter) reports the counters its engines
    expose. Prefix-cache hits, causal attention pairs, a speculative verify count and a vision
    term are not exposed by every build. They default to zero; the completion and token
    counters, which the decision cannot work without, are required and checked by the caller.
    ``verified_output_tokens`` defaults to the output tokens: a non-speculative decode
    verifies every generated token, so the acceptance ratio is one, not zero.
    """
    if key in snapshot:
        return snapshot[key]
    if key == 'verified_output_tokens':
        return snapshot.get('output_tokens', 0)
    return 0


def workload_from_delta(delta):
    """Normalize one window's raw completed-work counters to per-request work.

    The RouteServer window endpoint returns the raw deltas of the same counters a
    cumulative snapshot holds; this is the one place that turns them into the
    per-request features ``capacity.py`` scores.
    """
    required = ('requests', 'input_tokens', 'uncached_tokens', 'output_tokens')
    missing = [key for key in required if key not in delta]
    if missing:
        raise ValueError('Window workload is missing required counters: ' + repr(missing))
    values = {key: delta.get(key, 0) for key in
              ('requests', 'input_tokens', 'uncached_tokens', 'causal_attention_pairs',
               'output_tokens', 'verified_output_tokens', 'verify_steps',
               'vision_matmul_flops', 'image_attention_pairs')}
    if any(not math.isfinite(v) or v < 0 for v in values.values()):
        raise ValueError('Window workload counters are invalid')
    n = positive(values['requests'], 'completed requests')
    if values['uncached_tokens'] > values['input_tokens']:
        raise ValueError('Uncached tokens exceed input')
    output = positive(values['output_tokens'] / n, 'observed output length')
    verified = values['verified_output_tokens'] if 'verified_output_tokens' in delta else values['output_tokens']
    return dict(requests=n, uncached=values['uncached_tokens']/n,
                cached=(values['input_tokens']-values['uncached_tokens'])/n,
                pairs=(values['causal_attention_pairs']+values['image_attention_pairs'])/n, output=output,
                vision_matmul_flops=values['vision_matmul_flops']/n,
                context=values['input_tokens']/n+output/2,
                acceptance=(verified/values['verify_steps'] if values['verify_steps'] else 1.))


def workload_delta(previous, current):
    """Difference two cumulative completed-usage snapshots from one router epoch."""
    required = ('requests', 'input_tokens', 'uncached_tokens', 'output_tokens')
    missing = [key for key in required if key not in previous or key not in current]
    if missing:
        raise ValueError('Completed workload is missing required counters: ' + repr(missing))
    keys = ('requests', 'input_tokens', 'uncached_tokens', 'causal_attention_pairs',
            'output_tokens', 'verified_output_tokens', 'verify_steps')
    delta = {key: _counter(current, key) - _counter(previous, key) for key in keys}
    delta['vision_matmul_flops'] = current.get('vision_matmul_flops', 0) - previous.get('vision_matmul_flops', 0)
    delta['image_attention_pairs'] = current.get('image_attention_pairs', 0) - previous.get('image_attention_pairs', 0)
    if any(not math.isfinite(v) or v < 0 for v in delta.values()):
        raise ValueError('Completed workload counters reset or became invalid')
    return workload_from_delta(delta)


def population_mean(samples, *, max_gap_s=15):
    """Time-weighted potential D population over the samples' interval, keeping not-yet-ready P separate.

    Each sample applies until the next observation. Missing or unknown records
    disable a decision; they are not zero-load evidence. Pending P supply is
    included as potential work, never called a GPU batch.
    """
    start, end = samples[0]['at'], samples[-1]['at']
    if end <= start or len(samples) < 2:
        raise ValueError('Insufficient population interval')
    counts_by_sample=[]
    for sample in samples:
        pop=sample['snapshot']['decode_population']
        if (pop['fields'] != ['p_completed', 'p_pending', 'unknown']
                or set(pop['workers'])-set(sample['snapshot']['assignment']['roles'])):
            raise ValueError('Unexpected decode population schema/membership')
        values=[0,0,0]
        for counts in pop['workers'].values():
            if len(counts)!=3 or any(type(x) is not int or x<0 for x in counts):
                raise ValueError('Invalid population count')
            values=[x+y for x,y in zip(values,counts)]
        # Include the right endpoint: a newly unknown request must not permit
        # a role change just because it has zero weight in the left-hold mean.
        if values[2]:raise ValueError('Unknown terminal state in decode population')
        counts_by_sample.append(values)
    result = [0., 0., 0.]
    covered = 0.
    for left, right, values in zip(samples, samples[1:],counts_by_sample):
        a, b = left['at'], right['at']
        if not all(math.isfinite(t) for t in (a, b)) or b <= a:
            raise ValueError('Population observation clock is not increasing')
        if a >= end:  # after the last sample's time: a later pair goes back in time and raises above
            continue
        if b-a > max_gap_s:
            raise ValueError('Population observation gap')
        result = [x+(b-a)*y for x,y in zip(result, values)]
        covered += b-a
    return dict(p_completed=result[0]/covered, p_pending=result[1]/covered,
                potential=(result[0]+result[1])/covered, covered_s=covered)


def minute_slices(samples, seconds=60.):
    """Split one interval into floor(duration/seconds) nearly equal slices.

    Boundaries are actual observations shared by adjacent slices, so each
    slice's counters and population cover the same time.
    """
    at = [sample['at'] for sample in samples]
    count = int((at[-1]-at[0])//seconds)
    if count < 2:
        raise ValueError('Interval shorter than two workload slices')
    bounds = [0, *(bisect_left(at, at[0]+k*(at[-1]-at[0])/count) for k in range(1, count)),
              len(at)-1]
    if any(b <= a for a, b in zip(bounds, bounds[1:])):
        raise ValueError('Workload slice without observations')
    return [samples[a:b+1] for a, b in zip(bounds, bounds[1:])]
