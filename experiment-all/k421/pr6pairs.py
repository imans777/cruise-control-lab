import sys,re
L=[l.rstrip() for l in open(sys.argv[1]) if 'windows=' not in l]
blocks=[];cur=None
for l in L:
    if l.startswith('  GET proposals?'): cur=[l];blocks.append(cur)
    elif cur is not None and l.startswith('    '): cur.append(l)
    else: cur=None
ok=n=0
for a,b in zip(blocks,blocks[1:]):
    m=re.search(r'included_topics=(.*?)&',a[0])
    if not m: continue
    n+=1
    if 'excluded_topics=^(?!(%s)$).*&'%m.group(1) in b[0] and a[1:]==b[1:]: ok+=1
    else: print("DIFF",m.group(1))
print(f"pairs identical: {ok}/{n}")
