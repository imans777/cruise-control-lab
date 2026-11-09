#!/usr/bin/env python3
"""Resolve git conflict hunks in a file, one choice per hunk, in order.

  resolve.py FILE CHOICES     CHOICES: one letter per hunk, e.g. "otb-"
    o = ours (branch), t = theirs (the PR), b = ours then theirs, r = theirs then ours,
    m = ours, '  }', '', '  /**', theirs (two methods added at the same spot), - = leave the hunk as is
  resolve.py FILE --dup A-B   hunks A..B and the lines after B up to the next "  }" are two whole methods
                              interleaved: write that region once as ours, then once as theirs
  resolve.py FILE             list the hunks (number, line, size of each side)
"""
import re
import sys

path = sys.argv[1]
lines = open(path).read().split('\n')
out, hunks, i = [], [], 0
while i < len(lines):
    if lines[i].startswith('<<<<<<< '):
        start, ours, base, theirs, side = i, [], [], [], 'o'
        i += 1
        while not lines[i].startswith('>>>>>>> '):
            if lines[i].startswith('||||||| '):
                side = 'base'
            elif lines[i] == '=======':
                side = 't'
            else:
                {'o': ours, 'base': base, 't': theirs}[side].append(lines[i])
            i += 1
        hunks.append((start, ours, theirs, lines[start:i + 1]))
        out.append(len(hunks) - 1)
    else:
        out.append(lines[i])
    i += 1

if len(sys.argv) < 3:
    for n, (start, ours, theirs, _) in enumerate(hunks):
        print(f"hunk {n}: line {start + 1}, ours {len(ours)} lines, theirs {len(theirs)} lines")
    sys.exit(0)

if sys.argv[2] == '--dup':
    a, b = map(int, sys.argv[3].split('-'))
    first = out.index(a)
    last = out.index(b)
    end = last + 1
    while out[end] != '  }':
        end += 1
    region = out[first:end + 1]
    def version(which):
        v = []
        for item in region:
            v += (hunks[item][1] if which == 'o' else hunks[item][2]) if isinstance(item, int) else [item]
        return v
    out = out[:first] + version('o') + [''] + version('t') + out[end + 1:]
    res = []
    for item in out:
        res += hunks[item][3] if isinstance(item, int) else [item]
    open(path, 'w').write('\n'.join(res))
    print(f"{path}: hunks {a}-{b} written as two methods; run again to resolve the rest")
    sys.exit(0)

choices = sys.argv[2]
if len(choices) != len(hunks):
    sys.exit(f"{path}: {len(hunks)} hunks, {len(choices)} choices")
res = []
for item in out:
    if isinstance(item, int):
        _, ours, theirs, raw = hunks[item]
        res += {'o': ours, 't': theirs, 'b': ours + theirs, 'r': theirs + ours,
                'm': ours + ['  }', '', '  /**'] + theirs, '-': raw}[choices[item]]
    else:
        res.append(item)
open(path, 'w').write('\n'.join(res))
print(f"{path}: resolved {len(hunks) - choices.count('-')}/{len(hunks)} hunks")
